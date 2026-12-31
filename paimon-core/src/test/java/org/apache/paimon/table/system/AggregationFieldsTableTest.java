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

package org.apache.paimon.table.system;

import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.serializer.InternalRowSerializer;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.FileSystemSchemaManager;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.schema.SchemaUtils;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.TableTestBase;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.utils.BranchManager;

import org.apache.paimon.shade.guava30.com.google.common.collect.Multimap;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.apache.paimon.catalog.Identifier.SYSTEM_BRANCH_PREFIX;
import static org.apache.paimon.catalog.Identifier.SYSTEM_TABLE_SPLITTER;
import static org.apache.paimon.table.system.AggregationFieldsTable.extractFieldMultimap;
import static org.assertj.core.api.Assertions.assertThat;

/** Unit tests for {@link AggregationFieldsTable}. */
public class AggregationFieldsTableTest extends TableTestBase {

    private static final String tableName = "MyTable";
    private AggregationFieldsTable aggregationFieldsTable;
    private SchemaManager schemaManager;

    @BeforeEach
    public void before() throws Exception {
        Identifier identifier = identifier(tableName);
        Schema schema =
                Schema.newBuilder()
                        .column("product_id", DataTypes.INT())
                        .column("price", DataTypes.INT())
                        .column("sales", DataTypes.INT())
                        .primaryKey("product_id")
                        .option("merge-engine", "aggregation")
                        .option("fields.price.aggregate-function", "max")
                        .option("fields.sales.aggregate-function", "sum")
                        .option("fields.sales.ignore-retract", "true")
                        .build();
        catalog.createTable(identifier, schema, true);
        aggregationFieldsTable =
                (AggregationFieldsTable)
                        catalog.getTable(identifier(tableName + "$aggregation_fields"));

        FileIO fileIO = LocalFileIO.create();
        Path tablePath = new Path(String.format("%s/%s.db/%s", warehouse, database, tableName));
        schemaManager = new FileSystemSchemaManager(fileIO, tablePath);
    }

    @Test
    public void testAggregationFieldsRecord() throws Exception {
        List<InternalRow> expectRow = getExpectedResult();
        List<InternalRow> result = read(aggregationFieldsTable);
        assertThat(result).containsExactlyElementsOf(expectRow);
    }

    @Test
    public void testExcludeStatsAndMapOptions() throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("price", DataTypes.INT())
                        .column(
                                "attrs",
                                DataTypes.MAP(DataTypes.STRING().notNull(), DataTypes.INT()))
                        .primaryKey("id")
                        .option("merge-engine", "aggregation")
                        .option("fields.price.aggregate-function", "max")
                        .option("fields.price.stats-mode", "none")
                        .option("fields.attrs.map.storage-layout", "shared-shredding")
                        .option("fields.attrs.map.shared-shredding.max-columns", "32")
                        .option("fields.attrs.map.shared-shredding.column-placement-policy", "lru")
                        .build();
        catalog.createTable(identifier("orders"), schema, false);

        List<InternalRow> rows = read(catalog.getTable(identifier("orders$aggregation_fields")));
        assertThat(rows.get(1).getString(2).toString()).isEqualTo("[max]");
        assertThat(rows.get(1).getString(3).toString())
                .isEqualTo("[fields.price.aggregate-function]");
        assertThat(rows.get(2).getString(2).toString()).isEqualTo("[]");
        assertThat(rows.get(2).getString(3).toString()).isEqualTo("[]");
    }

    @Test
    public void testExcludeIndexOptions() throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("amount", DataTypes.INT())
                        .column("embedding", DataTypes.VECTOR(2, DataTypes.FLOAT()))
                        .primaryKey("id")
                        .option("bucket", "1")
                        .option("merge-engine", "aggregation")
                        .option("fields.amount.aggregate-function", "max")
                        .option("deletion-vectors.enabled", "true")
                        .option("global-index.btree.index-columns", "amount")
                        .option("fields.amount.index-options", "{\"block-size\":\"64 kb\"}")
                        .option("fields.amount.pk-btree.index.options", "{\"block-size\":\"8 kb\"}")
                        .option("pk-vector.index.columns", "embedding")
                        .option("fields.embedding.pk-vector.index.type", "ivf-flat")
                        .option("fields.embedding.pk-vector.index.options", "{\"nlist\":64}")
                        .option("fields.embedding.pk-vector.distance.metric", "l2")
                        .build();
        catalog.createTable(identifier("orders"), schema, false);

        List<InternalRow> rows = read(catalog.getTable(identifier("orders$aggregation_fields")));
        assertThat(rows.get(1).getString(2).toString()).isEqualTo("[max]");
        assertThat(rows.get(1).getString(3).toString())
                .isEqualTo("[fields.amount.aggregate-function]");
        assertThat(rows.get(2).getString(2).toString()).isEqualTo("[]");
        assertThat(rows.get(2).getString(3).toString()).isEqualTo("[]");
    }

    @Test
    public void testVectorMetricAliasesOnlyOnIndexedColumns() throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("price", DataTypes.INT())
                        .column("embedding", DataTypes.VECTOR(2, DataTypes.FLOAT()))
                        .primaryKey("id")
                        .option("bucket", "1")
                        .option("merge-engine", "aggregation")
                        .option("deletion-vectors.enabled", "true")
                        .option("global-index.ivf-flat.index-columns", "embedding,price.usd")
                        .option("fields.embedding.metric", "cosine")
                        .option("fields.embedding.distance.metric", "cosine")
                        .option("fields.embedding.nlist", "64")
                        .option("fields.price.aggregate-function", "custom")
                        .option("fields.price.metric", "first")
                        .option("fields.price.distance.metric", "second")
                        .option("fields.price.nlist", "third")
                        .option("fields.price.usd.metric", "fourth")
                        .build();
        catalog.createTable(identifier("orders"), schema, false);
        List<InternalRow> rows = read(catalog.getTable(identifier("orders$aggregation_fields")));
        assertThat(rows.get(1).getString(2).toString())
                .contains("custom", "first", "second", "third", "fourth");
        assertThat(rows.get(1).getString(3).toString())
                .contains(
                        "fields.price.metric",
                        "fields.price.distance.metric",
                        "fields.price.nlist",
                        "fields.price.usd.metric");
        assertThat(rows.get(2).getString(2).toString()).isEqualTo("[]");
        assertThat(rows.get(2).getString(3).toString()).isEqualTo("[]");
    }

    @Test
    public void testPreserveCustomOptionsWithMatchingSuffixes() throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("price", DataTypes.STRING())
                        .primaryKey("id")
                        .option("merge-engine", "aggregation")
                        .option("fields.price.aggregate-function", "custom")
                        .option("fields.price.usd.index-options", "first")
                        .option("fields.price.usd.stats-mode", "second")
                        .build();
        catalog.createTable(identifier("orders"), schema, false);

        // Without a price.usd column, these keys belong to the custom aggregator on price.
        List<InternalRow> rows = read(catalog.getTable(identifier("orders$aggregation_fields")));
        assertThat(rows.get(1).getString(2).toString()).contains("custom", "first", "second");
        assertThat(rows.get(1).getString(3).toString())
                .contains("fields.price.usd.index-options", "fields.price.usd.stats-mode");
    }

    @Test
    public void testExcludeOptionsForDottedColumns() throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("price", DataTypes.INT())
                        .column("price.usd", DataTypes.INT())
                        .column(
                                "price.attrs",
                                DataTypes.MAP(DataTypes.STRING().notNull(), DataTypes.INT()))
                        .primaryKey("id")
                        .option("merge-engine", "aggregation")
                        .option("bucket", "1")
                        .option("deletion-vectors.enabled", "true")
                        .option("fields.price.usd.aggregate-function", "sum")
                        .option("global-index.btree.index-columns", "price.usd")
                        .option("fields.price.usd.index-options", "{\"block-size\":\"64 kb\"}")
                        .option("fields.price.usd.stats-mode", "none")
                        .option("fields.price.attrs.map.storage-layout", "default")
                        .build();
        catalog.createTable(identifier("orders"), schema, false);

        List<InternalRow> rows = read(catalog.getTable(identifier("orders$aggregation_fields")));
        assertThat(rows)
                .extracting(row -> row.getString(2).toString())
                .containsExactly("[]", "[]", "[sum]", "[]");
        assertThat(rows)
                .extracting(row -> row.getString(3).toString())
                .containsExactly("[]", "[]", "[fields.price.usd.aggregate-function]", "[]");
    }

    @Test
    public void testBranchAggregationFieldsRecord() throws Exception {
        FileStoreTable table = (FileStoreTable) catalog.getTable(identifier(tableName));
        table.createBranch("b1");
        // verify that branch file exist
        BranchManager branchManager = table.branchManager();
        assertThat(branchManager.branchExists("b1")).isTrue();

        SchemaManager schemaManagerBranch = schemaManager.copyWithBranch("b1");
        SchemaUtils.forceCommit(
                schemaManagerBranch,
                Schema.newBuilder()
                        .column("product_id", DataTypes.INT())
                        .column("price", DataTypes.INT())
                        .column("sales", DataTypes.INT())
                        .primaryKey("product_id")
                        .option("merge-engine", "aggregation")
                        .option("fields.price.aggregate-function", "sum")
                        .option("fields.sales.aggregate-function", "sum")
                        .option("fields.sales.ignore-retract", "false")
                        .build());
        AggregationFieldsTable branchAggregationFieldsTable =
                (AggregationFieldsTable)
                        catalog.getTable(
                                identifier(
                                        tableName
                                                + SYSTEM_TABLE_SPLITTER
                                                + SYSTEM_BRANCH_PREFIX
                                                + "b1"
                                                + "$aggregation_fields"));
        List<InternalRow> expectRow = getExpectedResult();
        List<InternalRow> result = read(aggregationFieldsTable);
        assertThat(result).containsExactlyElementsOf(expectRow);

        expectRow = getExpectedResult(schemaManagerBranch);
        result = read(branchAggregationFieldsTable);
        assertThat(result).containsExactlyElementsOf(expectRow);
    }

    @Test
    public void testDottedColumnOptions() throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("amount", DataTypes.INT())
                        .column("amount.usd", DataTypes.INT())
                        .column("amount.usd.sum", DataTypes.INT())
                        .primaryKey("id")
                        .option("merge-engine", "aggregation")
                        .option("fields.amount.aggregate-function", "max")
                        .option("fields.amount.usd.aggregate-function", "sum")
                        .option("fields.amount.usd.sum.fail-on-overflow", "true")
                        .build();
        catalog.createTable(identifier("orders"), schema, false);

        List<InternalRow> rows = read(catalog.getTable(identifier("orders$aggregation_fields")));
        assertThat(rows.get(1).getString(2).toString()).isEqualTo("[max]");
        assertThat(rows.get(1).getString(3).toString())
                .isEqualTo("[fields.amount.aggregate-function]");
        assertThat(rows.get(2).getString(2).toString()).contains("sum", "true");
        assertThat(rows.get(2).getString(3).toString())
                .contains(
                        "fields.amount.usd.aggregate-function",
                        "fields.amount.usd.sum.fail-on-overflow");
        assertThat(rows.get(3).getString(3).toString()).isEqualTo("[]");
    }

    @Test
    public void testNamespacedOptionOnDottedColumn() throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("amount", DataTypes.INT())
                        .column("amount.usd", DataTypes.INT())
                        .primaryKey("id")
                        .option("merge-engine", "aggregation")
                        .option("fields.amount.aggregate-function", "max")
                        .option("fields.amount.usd.aggregate-function", "custom")
                        .option("fields.amount.usd.custom.inputs.distinct", "true")
                        .build();
        catalog.createTable(identifier("orders"), schema, false);

        List<InternalRow> rows = read(catalog.getTable(identifier("orders$aggregation_fields")));
        assertThat(rows.get(1).getString(2).toString()).isEqualTo("[max]");
        assertThat(rows.get(1).getString(3).toString())
                .isEqualTo("[fields.amount.aggregate-function]");
        assertThat(rows.get(2).getString(2).toString()).contains("custom", "true");
        assertThat(rows.get(2).getString(3).toString())
                .contains(
                        "fields.amount.usd.aggregate-function",
                        "fields.amount.usd.custom.inputs.distinct");
    }

    @Test
    public void testNamespacedAggregateOption() throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("price", DataTypes.STRING())
                        .primaryKey("id")
                        .option("merge-engine", "aggregation")
                        .option("fields.price.aggregate-function", "custom")
                        .option("fields.price.custom.inputs.distinct", "false")
                        .option("fields.price.usd.distinct", "true")
                        .option("fields.price.custom.distinct", "true")
                        .build();
        catalog.createTable(identifier("orders"), schema, false);
        List<InternalRow> rows = read(catalog.getTable(identifier("orders$aggregation_fields")));
        assertThat(rows.get(1).getString(2).toString()).contains("custom", "true", "false");
        assertThat(rows.get(1).getString(3).toString())
                .contains(
                        "fields.price.aggregate-function",
                        "fields.price.custom.distinct",
                        "fields.price.custom.inputs.distinct",
                        "fields.price.usd.distinct");
    }

    @Test
    public void testDefaultAggregateNamespace() throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("price", DataTypes.STRING())
                        .column("price.custom", DataTypes.INT())
                        .column("price.usd", DataTypes.INT())
                        .primaryKey("id")
                        .option("merge-engine", "aggregation")
                        .option("fields.default-aggregate-function", "custom")
                        .option("fields.price.custom.inputs.distinct", "true")
                        .option("fields.price.custom.distinct", "false")
                        .option("fields.price.usd.custom.inputs.distinct", "true")
                        .build();
        catalog.createTable(identifier("orders"), schema, false);
        List<InternalRow> rows = read(catalog.getTable(identifier("orders$aggregation_fields")));
        assertThat(rows.get(1).getString(2).toString()).isEqualTo("[true]");
        assertThat(rows.get(1).getString(3).toString())
                .isEqualTo("[fields.price.custom.inputs.distinct]");
        assertThat(rows.get(2).getString(2).toString()).isEqualTo("[false]");
        assertThat(rows.get(2).getString(3).toString()).isEqualTo("[fields.price.custom.distinct]");
        assertThat(rows.get(3).getString(2).toString()).isEqualTo("[true]");
        assertThat(rows.get(3).getString(3).toString())
                .isEqualTo("[fields.price.usd.custom.inputs.distinct]");
    }

    @Test
    public void testDefaultAggregateSkipsPrimaryKey() throws Exception {
        checkDefaultAggregateNamespace(
                defaultAggregateSchema()
                        .primaryKey("amount.custom")
                        .option("merge-engine", "aggregation"));
    }

    @Test
    public void testDefaultAggregateSkipsSequenceField() throws Exception {
        checkDefaultAggregateNamespace(
                defaultAggregateSchema()
                        .column("id", DataTypes.INT())
                        .primaryKey("id")
                        .option("merge-engine", "aggregation")
                        .option("sequence.field", "amount.custom"));
    }

    @Test
    public void testDefaultAggregateSkipsSequenceGroupOrderingField() throws Exception {
        checkDefaultAggregateNamespace(
                defaultAggregateSchema()
                        .column("id", DataTypes.INT())
                        .primaryKey("id")
                        .option("merge-engine", "partial-update")
                        .option("fields.amount.custom.sequence-group", "amount"));
    }

    private Schema.Builder defaultAggregateSchema() {
        return Schema.newBuilder()
                .column("amount", DataTypes.INT())
                .column("amount.custom", DataTypes.INT())
                .option("fields.amount.aggregate-function", "custom")
                .option("fields.default-aggregate-function", "custom");
    }

    private void checkDefaultAggregateNamespace(Schema.Builder builder) throws Exception {
        String key = "fields.amount.custom.custom.inputs.distinct";
        Schema schema = builder.option(key, "true").build();
        catalog.createTable(identifier("orders"), schema, false);

        List<InternalRow> rows = read(catalog.getTable(identifier("orders$aggregation_fields")));
        InternalRow amount = rows.get(0);
        assertThat(amount.getString(3).toString()).contains(key);
        assertThat(amount.getString(2).toString()).contains("custom", "true");
        InternalRow specialField = rows.get(1);
        assertThat(specialField.getString(3).toString()).isEqualTo("[]");
        assertThat(specialField.getString(2).toString()).isEqualTo("[]");
    }

    @Test
    public void testDroppedColumnNamedAfterAggregate() throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("amount", DataTypes.INT())
                        .column("amount.sum", DataTypes.INT())
                        .primaryKey("id")
                        .option("merge-engine", "aggregation")
                        .option("fields.amount.aggregate-function", "sum")
                        .option("fields.amount.sum.aggregate-function", "max")
                        .option("fields.amount.sum.ignore-retract", "true")
                        .build();
        catalog.createTable(identifier("orders"), schema, false);
        catalog.alterTable(identifier("orders"), SchemaChange.dropColumn("amount.sum"), false);
        List<InternalRow> rows = read(catalog.getTable(identifier("orders$aggregation_fields")));
        assertThat(rows.get(1).getString(2).toString()).isEqualTo("[sum]");
        assertThat(rows.get(1).getString(3).toString())
                .isEqualTo("[fields.amount.aggregate-function]");
    }

    @Test
    public void testExecuteFilterBeforeProjection() throws Exception {
        PredicateBuilder builder = new PredicateBuilder(AggregationFieldsTable.TABLE_TYPE);
        int fieldName = builder.indexOf("field_name");
        int function = builder.indexOf("function");
        Predicate filter = builder.equal(fieldName, BinaryString.fromString("price"));
        Predicate missing = builder.contains(fieldName, BinaryString.fromString("ZZZ_MISSING"));

        assertThat(readWithFilter(filter, function))
                .containsExactly(GenericRow.of(BinaryString.fromString("[max]")));
        assertThat(readWithFilter(missing, function)).isEmpty();
    }

    private List<InternalRow> getExpectedResult() {
        return getExpectedResult(schemaManager);
    }

    private List<InternalRow> getExpectedResult(SchemaManager schemaManager) {
        TableSchema schema = schemaManager.latest().get();
        Multimap<String, String> function =
                extractFieldMultimap(schema.options(), Map.Entry::getValue);
        Multimap<String, String> functionOptions =
                extractFieldMultimap(schema.options(), Map.Entry::getKey);

        GenericRow genericRow;
        List<InternalRow> expectedRow = new ArrayList<>();
        for (int i = 0; i < schema.fields().size(); i++) {
            String fieldName = schema.fields().get(i).name();
            genericRow =
                    GenericRow.of(
                            BinaryString.fromString(fieldName),
                            BinaryString.fromString(schema.fields().get(i).type().toString()),
                            BinaryString.fromString(function.get(fieldName).toString()),
                            BinaryString.fromString(functionOptions.get(fieldName).toString()),
                            BinaryString.fromString(schema.fields().get(i).description()));
            expectedRow.add(genericRow);
        }
        return expectedRow;
    }

    private List<InternalRow> readWithFilter(Predicate filter, int... projection) throws Exception {
        ReadBuilder readBuilder =
                aggregationFieldsTable
                        .newReadBuilder()
                        .withFilter(filter)
                        .withProjection(projection);
        RecordReader<InternalRow> reader =
                readBuilder.newRead().executeFilter().createReader(readBuilder.newScan().plan());
        InternalRowSerializer serializer = new InternalRowSerializer(readBuilder.readType());
        List<InternalRow> rows = new ArrayList<>();
        reader.forEachRemaining(row -> rows.add(serializer.copy(row)));
        return rows;
    }
}
