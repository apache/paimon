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
import org.apache.paimon.data.Decimal;
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.globalindex.DataEvolutionGlobalIndexScanner;
import org.apache.paimon.globalindex.GlobalIndexResult;
import org.apache.paimon.globalindex.IndexedSplit;
import org.apache.paimon.globalindex.ScanResult;
import org.apache.paimon.globalindex.sorted.SortedGlobalIndexScanner;
import org.apache.paimon.globalindex.sorted.SortedGlobalIndexTestUtils;
import org.apache.paimon.io.CompactIncrement;
import org.apache.paimon.io.DataIncrement;
import org.apache.paimon.predicate.ArrayFieldTransform;
import org.apache.paimon.predicate.FieldRef;
import org.apache.paimon.predicate.LeafPredicate;
import org.apache.paimon.predicate.NullTransform;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.QueryAuthSplit;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.table.source.TableScan;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.InstantiationUtil;
import org.apache.paimon.utils.JsonSerdeUtil;
import org.apache.paimon.utils.Range;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests the multivalue global index on Data Evolution tables. */
public class ArrayFieldMultiValueGlobalIndexTableTest extends DataEvolutionTestBase {

    @Override
    protected Schema schemaDefault() {
        return Schema.newBuilder()
                .column("id", DataTypes.INT())
                .column(
                        "tags",
                        DataTypes.ARRAY(
                                new RowType(
                                        Arrays.asList(
                                                new DataField(10, "key", DataTypes.INT()),
                                                new DataField(11, "value", DataTypes.INT())))))
                .option("fields.tags.index-options", "{\"fields\":\"key,value\"}")
                .option("bucket", "-1")
                .option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true")
                .option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true")
                .option(CoreOptions.GLOBAL_INDEX_ENABLED.key(), "true")
                .build();
    }

    @Test
    void childSelectionIsColumnScopedAcrossIncrementalBuilds() throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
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
                        .option("bucket", "-1")
                        .option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true")
                        .option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true")
                        .option(CoreOptions.GLOBAL_INDEX_ENABLED.key(), "true")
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
            buildIndex(getTableDefault(), "tags", "actors");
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
        createTableDefault();
        for (int batch = 0; batch < batches; batch++) {
            String children = batch == 0 ? "key" : "key,value";
            catalog.alterTable(
                    identifier(),
                    SchemaChange.setOption(
                            "fields.tags.index-options", "{\"fields\":\"" + children + "\"}"),
                    false);
            FileStoreTable table = getTableDefault();
            write(table, GenericRow.of(batch, array(GenericRow.of(1, 7))));
            buildIndex(table);
        }
        FileStoreTable table =
                getTableDefault()
                        .copy(
                                Collections.singletonMap(
                                        CoreOptions.SCALAR_INDEX_SEARCH_MODE.key(), mode));
        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        Predicate predicate = builder.arrayContains("tags.value", 7);
        try (DataEvolutionGlobalIndexScanner scanner =
                DataEvolutionGlobalIndexScanner.create(table, null, predicate).get()) {
            GlobalIndexResult result =
                    scanner.scan(predicate)
                            .orElseGet(GlobalIndexResult::createEmpty)
                            .or(scanner.unindexedRows(predicate));
            if (mode.equals("fast")) {
                if (batches == 1) {
                    assertThat(result.results()).isEmpty();
                } else {
                    assertThat(result.results()).containsExactly(1L);
                }
            } else if (batches == 1) {
                assertThat(result.results()).containsExactly(0L);
            } else {
                assertThat(result.results()).containsExactly(0L, 1L);
            }
        }
    }

    @Test
    void deferredFastUsesIndexedChildCoverage() throws Exception {
        createTableDefault();
        for (int batch = 0; batch < 2; batch++) {
            catalog.alterTable(
                    identifier(),
                    SchemaChange.setOption(
                            "fields.tags.index-options",
                            batch == 0 ? "{\"fields\":\"key\"}" : "{\"fields\":\"key,value\"}"),
                    false);
            FileStoreTable table = getTableDefault();
            write(table, GenericRow.of(batch, array(GenericRow.of(1, 7))));
            buildIndex(table);
        }
        FileStoreTable table =
                getTableDefault()
                        .copy(
                                Collections.singletonMap(
                                        CoreOptions.SCALAR_INDEX_SEARCH_MODE.key(), "fast"));
        Predicate predicate = new PredicateBuilder(table.rowType()).arrayContains("tags.value", 7);
        for (boolean deferred : new boolean[] {false, true}) {
            FileStoreTable source =
                    table.copy(
                            Collections.singletonMap(
                                    CoreOptions.GLOBAL_INDEX_QUERY_IN_READER_ENABLED.key(),
                                    Boolean.toString(deferred)));
            ReadBuilder read = source.newReadBuilder().withFilter(predicate);
            List<Split> splits = read.newScan().plan().splits();
            for (boolean serialized : new boolean[] {false, true}) {
                List<Integer> ids = new ArrayList<>();
                for (Split split : splits) {
                    try (RecordReader<InternalRow> reader =
                            read.newRead()
                                    .executeFilter()
                                    .createReader(
                                            serialized ? InstantiationUtil.clone(split) : split)) {
                        reader.forEachRemaining(row -> ids.add(row.getInt(0)));
                    }
                }
                assertThat(ids).containsExactly(1);
            }
        }
    }

    @Test
    void renameIndexedChildRequiresUpdatedSelector() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();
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
        createTableDefault();
        catalog.alterTable(
                identifier(),
                SchemaChange.setOption("fields.tags.index-options", "{\"fields\":\"key\"}"),
                false);
        FileStoreTable table = getTableDefault();
        write(
                table,
                GenericRow.of(1, array(GenericRow.of(1, 7), GenericRow.of(2, 8))),
                GenericRow.of(2, array(GenericRow.of(2, 7))),
                GenericRow.of(3, null));
        buildIndex(table);
        for (boolean deferred : new boolean[] {false, true}) {
            FileStoreTable source =
                    getTableDefault()
                            .copy(
                                    Collections.singletonMap(
                                            CoreOptions.GLOBAL_INDEX_QUERY_IN_READER_ENABLED.key(),
                                            Boolean.toString(deferred)));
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
                ReadBuilder read =
                        source.newReadBuilder().withFilter(predicate).withProjection(new int[] {0});
                assertThat(projectedIds(read, read.newScan().plan())).containsExactly(1);
            }
            Predicate disjunction =
                    PredicateBuilder.or(
                            builder.arrayContains("tags.key", 1),
                            builder.arrayContains("tags.value", 7));
            ReadBuilder read =
                    source.newReadBuilder().withFilter(disjunction).withProjection(new int[] {0});
            assertThat(projectedIds(read, read.newScan().plan())).containsExactlyInAnyOrder(1, 2);
        }
    }

    @Test
    void changedIndexedChildTypeInvalidatesIndex() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();
        write(table, GenericRow.of(1, array(GenericRow.of(1, 7))));
        buildIndex(table);
        catalog.alterTable(
                identifier(),
                SchemaChange.updateColumnType(
                        new String[] {"tags", "element", "key"}, DataTypes.BIGINT(), false),
                false);
        table = getTableDefault();
        org.apache.paimon.globalindex.DataEvolutionIndexSchema compatibility =
                new org.apache.paimon.globalindex.DataEvolutionIndexSchema(table);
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
        createTableDefault();
        FileStoreTable table = getTableDefault();
        write(table, GenericRow.of(1, array(GenericRow.of(1, 10))));
        buildIndex(table);
        catalog.alterTable(
                identifier(),
                SchemaChange.setOption("global-index.column-update-action", "IGNORE"),
                false);
        table = getTableDefault();
        BatchWriteBuilder writes = table.newBatchWriteBuilder();
        try (BatchTableWrite writer =
                        writes.newWrite()
                                .withWriteType(
                                        table.rowType()
                                                .project(Collections.singletonList("tags")));
                BatchTableCommit commit = writes.newCommit()) {
            writer.write(GenericRow.of(array(GenericRow.of(2, 20))));
            List<CommitMessage> messages = writer.prepareCommit();
            setFirstRowId(messages, 0);
            commit.commit(messages);
        }
        table = getTableDefault();
        Predicate oldValue = new PredicateBuilder(table.rowType()).arrayContains("tags.key", 1);
        ReadBuilder read = table.newReadBuilder().withFilter(oldValue);

        assertThat(readIds(table, oldValue)).isEmpty();
        ReadBuilder projected =
                table.newReadBuilder().withFilter(oldValue).withProjection(new int[] {0});

        assertThat(projectedIds(projected, projected.newScan().plan())).isEmpty();
        buildIndex(table);
        table = getTableDefault();
        Predicate newValue = new PredicateBuilder(table.rowType()).arrayContains("tags.key", 2);
        assertThat(readIds(table, newValue)).containsExactly(1);
    }

    @Test
    public void testArrayFieldIndexAndIncrementalCoverage() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();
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
    public void testIndexCandidatesAreRecheckedAfterSerializationAndProjection() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();
        write(
                table,
                GenericRow.of(1, array(GenericRow.of(1, 2))),
                GenericRow.of(2, array(GenericRow.of(2, 2))),
                GenericRow.of(3, array(GenericRow.of(1, 3))));
        buildIndex(table);
        table = getTableDefault();
        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        Predicate keyOne = builder.arrayContains("tags.key", 1);
        ReadBuilder read = table.newReadBuilder().withFilter(keyOne).withProjection(new int[] {0});
        TableScan.Plan plan = read.newScan().plan();

        List<Split> restored = new ArrayList<>();
        for (Split split : plan.splits()) {
            restored.add(
                    InstantiationUtil.deserializeObject(
                            InstantiationUtil.serializeObject(split), getClass().getClassLoader()));
        }

        assertThat(projectedIds(read, () -> restored)).containsExactlyInAnyOrder(1, 3);

        TableQueryAuthResult masked =
                new TableQueryAuthResult(
                        null,
                        Collections.singletonMap(
                                "tags", JsonSerdeUtil.toFlatJson(NullTransform.INSTANCE)));
        List<Split> authed = new ArrayList<>();
        for (Split split : restored) {
            authed.add(new QueryAuthSplit(split, masked));
        }
        assertThat(projectedIds(read, () -> authed)).isEmpty();

        FileStoreTable deferred =
                table.copy(
                        Collections.singletonMap(
                                CoreOptions.GLOBAL_INDEX_QUERY_IN_READER_ENABLED.key(), "true"));
        ReadBuilder deferredRead =
                deferred.newReadBuilder().withFilter(keyOne).withProjection(new int[] {0});
        assertThat(projectedIds(deferredRead, deferredRead.newScan().plan()))
                .containsExactlyInAnyOrder(1, 3);

        Predicate residual = PredicateBuilder.and(keyOne, builder.equal(0, 3));
        ReadBuilder changed =
                table.newReadBuilder().withFilter(residual).withProjection(new int[] {0});
        assertThat(projectedIds(changed, () -> restored)).containsExactly(3);
        TableScan.Plan residualPlan = changed.newScan().plan();

        assertThat(projectedIds(changed, residualPlan)).containsExactly(3);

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
        ReadBuilder incomplete =
                getTableDefault().newReadBuilder().withFilter(keyOne).withProjection(new int[] {0});
        TableScan.Plan incompletePlan = incomplete.newScan().plan();

        assertThat(projectedIds(incomplete, incompletePlan)).containsExactlyInAnyOrder(1, 3, 5);
    }

    private List<Integer> projectedIds(ReadBuilder read, TableScan.Plan plan) throws Exception {
        List<Integer> ids = new ArrayList<>();
        read.newRead()
                .executeFilter()
                .createReader(plan)
                .forEachRemaining(row -> ids.add(row.getInt(0)));
        return ids;
    }

    @ParameterizedTest
    @MethodSource("literalEqualityCases")
    public void testLiteralEqualityBeforeAndAfterIndex(
            DataType type, Object stored, Object literal, boolean matches) throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column(
                                "tags",
                                DataTypes.ARRAY(RowType.of(new DataField(10, "value", type))))
                        .option("fields.tags.index-options", "{\"fields\":\"value\"}")
                        .option("bucket", "-1")
                        .option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true")
                        .option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true")
                        .option(CoreOptions.GLOBAL_INDEX_ENABLED.key(), "true")
                        .build();
        catalog.createTable(identifier(), schema, false);
        FileStoreTable table = getTableDefault();
        write(table, GenericRow.of(1, array(GenericRow.of(stored))), GenericRow.of(2, null));
        Predicate predicate =
                new PredicateBuilder(table.rowType())
                        .arrayContains(
                                new ArrayFieldTransform(
                                        new FieldRef(1, "tags", table.rowType().getTypeAt(1)),
                                        ((RowType)
                                                        ((ArrayType) table.rowType().getTypeAt(1))
                                                                .getElementType())
                                                .getField("value")
                                                .id()),
                                literal);
        List<Integer> expected = matches ? Collections.singletonList(1) : Collections.emptyList();
        assertThat(readIdsWithFallback(table, predicate)).isEqualTo(expected);
        buildIndex(table);
        ReadBuilder read =
                getTableDefault()
                        .newReadBuilder()
                        .withFilter(predicate)
                        .withProjection(new int[] {0});
        assertThat(projectedIds(read, read.newScan().plan())).isEqualTo(expected);
        Predicate restoredPredicate = InstantiationUtil.clone(predicate);
        assertThat(restoredPredicate).isEqualTo(predicate);
        Predicate jsonPredicate =
                JsonSerdeUtil.fromJson(JsonSerdeUtil.toJson(predicate), Predicate.class);
        assertThat(jsonPredicate).isEqualTo(predicate);
        ReadBuilder restoredRead =
                getTableDefault()
                        .newReadBuilder()
                        .withFilter(restoredPredicate)
                        .withProjection(new int[] {0});
        assertThat(projectedIds(restoredRead, restoredRead.newScan().plan())).isEqualTo(expected);
        for (boolean deferred : new boolean[] {false, true}) {
            FileStoreTable source =
                    getTableDefault()
                            .copy(
                                    Collections.singletonMap(
                                            CoreOptions.GLOBAL_INDEX_QUERY_IN_READER_ENABLED.key(),
                                            String.valueOf(deferred)));
            ReadBuilder splitRead =
                    source.newReadBuilder().withFilter(predicate).withProjection(new int[] {0});
            List<Split> restoredSplits = new ArrayList<>();
            for (Split split : splitRead.newScan().plan().splits()) {
                restoredSplits.add(InstantiationUtil.clone(split));
            }
            assertThat(projectedIds(splitRead, () -> restoredSplits)).isEqualTo(expected);
            if (type instanceof org.apache.paimon.types.DecimalType && matches) {
                Predicate different =
                        new PredicateBuilder(source.rowType())
                                .arrayContains("tags.value", decimal("0.10", 8, 2));
                ReadBuilder differentRead =
                        source.newReadBuilder().withFilter(different).withProjection(new int[] {0});
                assertThat(projectedIds(differentRead, () -> restoredSplits)).isEmpty();
            }
        }
    }

    @ParameterizedTest
    @MethodSource("jsonLiteralCases")
    public void testJsonBeforeAndAfterIndex(
            DataType type, Object stored, String replacement, boolean matches) throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column(
                                "tags",
                                DataTypes.ARRAY(RowType.of(new DataField(10, "value", type))))
                        .option("fields.tags.index-options", "{\"fields\":\"value\"}")
                        .option("bucket", "-1")
                        .option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true")
                        .option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true")
                        .option(CoreOptions.GLOBAL_INDEX_ENABLED.key(), "true")
                        .build();
        catalog.createTable(identifier(), schema, false);
        FileStoreTable table = getTableDefault();
        write(table, GenericRow.of(1, array(GenericRow.of(stored))), GenericRow.of(2, null));
        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        List<Predicate> predicates = new ArrayList<>();
        for (Predicate predicate :
                new Predicate[] {
                    builder.arrayContains("tags.value", stored),
                    builder.arraysOverlap("tags.value", Collections.singletonList(stored)),
                    builder.arrayContainsAll("tags.value", Collections.singletonList(stored))
                }) {
            String json = JsonSerdeUtil.toJson(predicate);
            if (replacement != null) {
                json =
                        json.replace(
                                JsonSerdeUtil.toJson(
                                        ((LeafPredicate) predicate).literalsForJson().get(0)),
                                JsonSerdeUtil.toJson(replacement));
            }
            predicates.add(JsonSerdeUtil.fromJson(json, Predicate.class));
        }
        List<Integer> expected = matches ? Collections.singletonList(1) : Collections.emptyList();
        for (Predicate predicate : predicates) {
            assertThat(readIdsWithFallback(table, predicate)).isEqualTo(expected);
            assertThat(readIdsWithFallback(table, InstantiationUtil.clone(predicate)))
                    .isEqualTo(expected);
        }
        buildIndex(table);
        for (boolean deferred : new boolean[] {false, true}) {
            FileStoreTable source =
                    getTableDefault()
                            .copy(
                                    Collections.singletonMap(
                                            CoreOptions.GLOBAL_INDEX_QUERY_IN_READER_ENABLED.key(),
                                            String.valueOf(deferred)));
            for (Predicate predicate : predicates) {
                ReadBuilder read =
                        source.newReadBuilder().withFilter(predicate).withProjection(new int[] {0});
                List<Split> splits = new ArrayList<>();
                for (Split split : read.newScan().plan().splits()) {
                    splits.add(InstantiationUtil.clone(split));
                }
                assertThat(projectedIds(read, () -> splits)).isEqualTo(expected);
            }
        }
    }

    @ParameterizedTest
    @MethodSource("invalidJsonLiteralCases")
    public void testInvalidJsonBeforeAndAfterIndex(DataType type, Object stored, String rawJson)
            throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column(
                                "tags",
                                DataTypes.ARRAY(RowType.of(new DataField(10, "value", type))))
                        .option("fields.tags.index-options", "{\"fields\":\"value\"}")
                        .option("bucket", "-1")
                        .option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true")
                        .option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true")
                        .option(CoreOptions.GLOBAL_INDEX_ENABLED.key(), "true")
                        .build();
        catalog.createTable(identifier(), schema, false);
        FileStoreTable table = getTableDefault();
        write(table, GenericRow.of(1, array(GenericRow.of(stored))));
        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        for (boolean indexed : new boolean[] {false, true}) {
            if (indexed) {
                buildIndex(table);
            }
            for (Predicate predicate :
                    new Predicate[] {
                        builder.arrayContains("tags.value", stored),
                        builder.arraysOverlap("tags.value", Collections.singletonList(stored)),
                        builder.arrayContainsAll("tags.value", Collections.singletonList(stored))
                    }) {
                String json = JsonSerdeUtil.toJson(predicate);
                Predicate restored = JsonSerdeUtil.fromJson(json, Predicate.class);
                ReadBuilder read =
                        getTableDefault()
                                .newReadBuilder()
                                .withFilter(InstantiationUtil.clone(restored))
                                .withProjection(new int[] {0});
                assertThat(projectedIds(read, read.newScan().plan())).containsExactly(1);
                String invalid =
                        json.replace(
                                JsonSerdeUtil.toJson(
                                        ((LeafPredicate) predicate).literalsForJson().get(0)),
                                rawJson);
                assertThatThrownBy(() -> JsonSerdeUtil.fromJson(invalid, Predicate.class))
                        .isInstanceOf(RuntimeException.class);
            }
        }
    }

    private static Stream<Arguments> invalidJsonLiteralCases() {
        return Stream.of(
                Arguments.of(DataTypes.TINYINT(), (byte) 1, "257"),
                Arguments.of(DataTypes.TINYINT(), Byte.MIN_VALUE, "-129"),
                Arguments.of(DataTypes.SMALLINT(), Short.MAX_VALUE, "32768"),
                Arguments.of(DataTypes.INT(), Integer.MAX_VALUE, "2147483648"),
                Arguments.of(DataTypes.BIGINT(), Long.MAX_VALUE, "9223372036854775808"),
                Arguments.of(DataTypes.SMALLINT(), (short) 1, "65537"),
                Arguments.of(DataTypes.INT(), 1, "1.9"),
                Arguments.of(DataTypes.BIGINT(), 1L, "18446744073709551617"),
                Arguments.of(DataTypes.INT(), 0, "1e-400"),
                Arguments.of(DataTypes.FLOAT(), Float.POSITIVE_INFINITY, "\"1e39\""),
                Arguments.of(DataTypes.DOUBLE(), 0.0d, "\"1e-400\""),
                Arguments.of(DataTypes.DOUBLE(), 0.0d, "1e-400"),
                Arguments.of(DataTypes.TIME(3), 43200123, "\"12:00:00.1239\""),
                Arguments.of(DataTypes.DATE(), 0, "\"+999999999-01-01\""),
                Arguments.of(
                        DataTypes.TIMESTAMP(3),
                        Timestamp.fromEpochMillis(0),
                        "\"+999999999-01-01T00:00:00\""),
                Arguments.of(
                        DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(3),
                        Timestamp.fromEpochMillis(0),
                        "\"+999999999-01-01T00:00:00Z\""));
    }

    private static Stream<Arguments> jsonLiteralCases() {
        return Stream.of(
                Arguments.of(DataTypes.DECIMAL(8, 2), decimal("1.00", 8, 2), "1.001", false),
                Arguments.of(DataTypes.DECIMAL(8, 2), decimal("1.00", 8, 2), "1.0", true),
                Arguments.of(
                        DataTypes.TIMESTAMP(3),
                        Timestamp.fromEpochMillis(10),
                        "1970-01-01T00:00:00.010000001",
                        false),
                Arguments.of(
                        DataTypes.TIMESTAMP(3),
                        Timestamp.fromEpochMillis(10),
                        "1970-01-01T00:00:00.010",
                        true),
                Arguments.of(
                        DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(3),
                        Timestamp.fromEpochMillis(10),
                        "1970-01-01T00:00:00.010000001Z",
                        false),
                Arguments.of(
                        DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(3),
                        Timestamp.fromEpochMillis(10),
                        "1970-01-01T00:00:00.010Z",
                        true),
                Arguments.of(
                        DataTypes.TIMESTAMP(9),
                        Timestamp.fromEpochMillis(10, 1),
                        "1970-01-01T00:00:00.010000001",
                        true),
                Arguments.of(
                        DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(9),
                        Timestamp.fromEpochMillis(10, 1),
                        "1970-01-01T00:00:00.010000001Z",
                        true),
                Arguments.of(DataTypes.BYTES(), new byte[] {0, (byte) 255, 127}, null, true),
                Arguments.of(DataTypes.BINARY(3), new byte[] {0, (byte) 255, 127}, null, true));
    }

    private static Stream<Arguments> literalEqualityCases() {
        return Stream.of(
                Arguments.of(
                        DataTypes.DECIMAL(8, 2), decimal("1.00", 8, 2), decimal("1.0", 8, 1), true),
                Arguments.of(
                        DataTypes.DECIMAL(8, 2),
                        decimal("1.00", 8, 2),
                        decimal("1.001", 8, 3),
                        false),
                Arguments.of(
                        DataTypes.DECIMAL(8, 2),
                        decimal("1.00", 8, 2),
                        decimal("1000000000000000000", 20, 0),
                        false),
                Arguments.of(
                        DataTypes.DECIMAL(20, 2),
                        decimal("1.00", 20, 2),
                        decimal("1.0", 20, 1),
                        true),
                Arguments.of(
                        DataTypes.TIMESTAMP(3),
                        Timestamp.fromEpochMillis(10),
                        Timestamp.fromEpochMillis(10, 1),
                        false),
                Arguments.of(
                        DataTypes.TIMESTAMP(3),
                        Timestamp.fromEpochMillis(10),
                        Timestamp.fromEpochMillis(10),
                        true),
                Arguments.of(
                        DataTypes.TIMESTAMP(9),
                        Timestamp.fromEpochMillis(10, 1),
                        Timestamp.fromEpochMillis(10, 1),
                        true),
                Arguments.of(
                        DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(3),
                        Timestamp.fromEpochMillis(10),
                        Timestamp.fromEpochMillis(10, 1),
                        false),
                Arguments.of(DataTypes.FLOAT(), Float.NaN, Float.intBitsToFloat(0x7fc00001), true),
                Arguments.of(DataTypes.DOUBLE(), -0.0d, 0.0d, false));
    }

    private static Decimal decimal(String value, int precision, int scale) {
        return Decimal.fromBigDecimal(new BigDecimal(value), precision, scale);
    }

    private void buildIndex(FileStoreTable table, String... columns) throws Exception {
        for (String column : columns.length == 0 ? new String[] {"tags"} : columns) {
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

        List<Integer> ids = new ArrayList<>();
        readBuilder
                .newRead()
                .executeFilter()
                .createReader(plan)
                .forEachRemaining(row -> ids.add(row.getInt(0)));
        return ids;
    }

    private GenericArray array(Object... elements) {
        return new GenericArray(elements);
    }
}
