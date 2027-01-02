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

import org.apache.paimon.CoreOptions;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.data.serializer.InternalRowSerializer;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.schema.FileSystemSchemaManager;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.TableTestBase;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.TableRead;
import org.apache.paimon.types.DataTypes;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.apache.paimon.utils.JsonSerdeUtil.toFlatJson;
import static org.assertj.core.api.Assertions.assertThat;

/** Unit tests for {@link SchemasTable}. */
public class SchemasTableTest extends TableTestBase {

    private SchemasTable schemasTable;
    private SchemaManager schemaManager;

    @BeforeEach
    public void before() throws Exception {
        Identifier identifier = identifier("T");
        Schema schema =
                Schema.newBuilder()
                        .column("pk", DataTypes.INT())
                        .column("pt", DataTypes.INT())
                        .column("col1", DataTypes.INT())
                        .partitionKeys("pt")
                        .primaryKey("pk", "pt")
                        .option(CoreOptions.CHANGELOG_PRODUCER.key(), "input")
                        .build();
        catalog.createTable(identifier, schema, true);
        schemasTable = (SchemasTable) catalog.getTable(identifier("T$schemas"));

        FileIO fileIO = LocalFileIO.create();
        Path tablePath = new Path(String.format("%s/%s.db/%s", warehouse, database, "T"));
        schemaManager = new FileSystemSchemaManager(fileIO, tablePath);
    }

    @Test
    public void testSchemasTable() throws Exception {
        List<InternalRow> expectRow = getExpectedResult();
        List<InternalRow> result = read(schemasTable);
        assertThat(result).containsExactlyElementsOf(expectRow);
    }

    @Test
    public void testReadSchemasWithInFilterContainingUnknownId() throws Exception {
        PredicateBuilder builder = new PredicateBuilder(schemasTable.rowType());
        Predicate predicate =
                builder.in(
                        schemasTable.rowType().getFieldNames().indexOf("schema_id"),
                        Arrays.asList(0L, 99L));

        ReadBuilder readBuilder = schemasTable.newReadBuilder().withFilter(predicate);
        List<InternalRow> result = new ArrayList<>();
        InternalRowSerializer serializer = new InternalRowSerializer(schemasTable.rowType());
        readBuilder
                .newRead()
                .createReader(readBuilder.newScan().plan())
                .forEachRemaining(row -> result.add(serializer.copy(row)));

        assertThat(result).containsExactlyElementsOf(getExpectedResult());
    }

    @Test
    public void testInFilterWithNull() throws Exception {
        catalog.alterTable(identifier("T"), SchemaChange.addColumn("col2", DataTypes.INT()), false);
        PredicateBuilder builder = new PredicateBuilder(schemasTable.rowType());
        int id = builder.indexOf("schema_id");

        assertThat(readWithFilter(builder.in(id, Arrays.asList(null, 1L))))
                .containsExactly(toExpectedRow(schemaManager.schema(1L)));
    }

    @Test
    public void testExecuteFilter() throws Exception {
        PredicateBuilder builder = new PredicateBuilder(schemasTable.rowType());
        int fields = builder.indexOf("fields");

        assertThat(readWithFilter(builder.contains(fields, BinaryString.fromString("ZZZ")), true))
                .isEmpty();
        assertThat(readWithFilter(builder.contains(fields, BinaryString.fromString("col1")), true))
                .containsExactlyElementsOf(getExpectedResult());
        assertThat(readWithFilter(null, true)).containsExactlyElementsOf(getExpectedResult());
    }

    @Test
    public void testExecuteFilterWithSchemaId() throws Exception {
        catalog.alterTable(identifier("T"), SchemaChange.addColumn("col2", DataTypes.INT()), false);
        PredicateBuilder builder = new PredicateBuilder(schemasTable.rowType());
        int id = builder.indexOf("schema_id");
        int fields = builder.indexOf("fields");
        Predicate noMatch =
                PredicateBuilder.and(
                        builder.equal(id, 0L),
                        builder.contains(fields, BinaryString.fromString("col2")));
        Predicate match =
                PredicateBuilder.and(
                        builder.in(id, Arrays.asList(1L, 99L)),
                        builder.contains(fields, BinaryString.fromString("col1")));

        assertThat(readWithFilter(noMatch, true)).isEmpty();
        assertThat(readWithFilter(match, true))
                .containsExactly(toExpectedRow(schemaManager.schema(1L)));
    }

    @Test
    public void testInFilterWithDuplicateIds() throws Exception {
        PredicateBuilder builder = new PredicateBuilder(schemasTable.rowType());
        int id = builder.indexOf("schema_id");
        Predicate predicate = builder.in(id, Arrays.asList(0L, 0L));

        assertThat(readWithFilter(predicate, true, id)).containsExactly(GenericRow.of(0L));
    }

    @Test
    public void testExecuteFilterBeforeProjection() throws Exception {
        catalog.alterTable(identifier("T"), SchemaChange.addColumn("col2", DataTypes.INT()), false);
        PredicateBuilder builder = new PredicateBuilder(schemasTable.rowType());
        int id = builder.indexOf("schema_id");
        int fields = builder.indexOf("fields");

        Predicate noMatch = builder.contains(fields, BinaryString.fromString("ZZZ"));
        Predicate match = builder.contains(fields, BinaryString.fromString("col2"));

        assertThat(readWithFilter(noMatch, true, id)).isEmpty();
        assertThat(readWithFilter(match, true, id)).containsExactly(GenericRow.of(1L));
    }

    @Test
    public void testReadSchemasWithEqualFilterOnUnknownId() throws Exception {
        PredicateBuilder builder = new PredicateBuilder(schemasTable.rowType());
        Predicate predicate =
                builder.equal(schemasTable.rowType().getFieldNames().indexOf("schema_id"), 99L);

        ReadBuilder readBuilder = schemasTable.newReadBuilder().withFilter(predicate);
        List<InternalRow> result = new ArrayList<>();
        readBuilder
                .newRead()
                .createReader(readBuilder.newScan().plan())
                .forEachRemaining(result::add);

        assertThat(result).isEmpty();
    }

    @Test
    public void testReadSchemasWithOutOfRangeFilterReturnsEmpty() throws Exception {
        // commit a second schema so the latest schema id is 1
        catalog.alterTable(identifier("T"), SchemaChange.setOption("k", "v"), false);
        assertThat(read(schemasTable)).hasSize(2);

        PredicateBuilder builder = new PredicateBuilder(schemasTable.rowType());
        int schemaIdIdx = schemasTable.rowType().getFieldNames().indexOf("schema_id");

        List<Predicate> outOfRange = new ArrayList<>();
        // lower bound above the latest schema id
        outOfRange.add(builder.greaterThan(schemaIdIdx, 99L));
        // upper bound below the first schema id
        outOfRange.add(builder.lessThan(schemaIdIdx, -1L));
        // lower bound above the upper bound, both within [0, latest]
        outOfRange.add(
                PredicateBuilder.and(
                        builder.greaterThan(schemaIdIdx, 0L), builder.lessThan(schemaIdIdx, 1L)));

        for (Predicate predicate : outOfRange) {
            assertThat(readWithFilter(predicate)).isEmpty();
        }

        // the bounds of [0, latest] still return their schema
        assertThat(readWithFilter(builder.lessOrEqual(schemaIdIdx, 0L)))
                .containsExactly(toExpectedRow(schemaManager.schema(0L)));
        assertThat(readWithFilter(builder.greaterOrEqual(schemaIdIdx, 1L)))
                .containsExactly(toExpectedRow(schemaManager.schema(1L)));
    }

    private List<InternalRow> readWithFilter(Predicate predicate) throws Exception {
        return readWithFilter(predicate, false);
    }

    private List<InternalRow> readWithFilter(
            Predicate predicate, boolean executeFilter, int... projection) throws Exception {
        ReadBuilder readBuilder = schemasTable.newReadBuilder().withFilter(predicate);
        if (projection.length > 0) {
            readBuilder.withProjection(projection);
        }
        TableRead read = readBuilder.newRead();
        if (executeFilter) {
            read = read.executeFilter();
        }
        List<InternalRow> result = new ArrayList<>();
        InternalRowSerializer serializer = new InternalRowSerializer(readBuilder.readType());
        read.createReader(readBuilder.newScan().plan())
                .forEachRemaining(row -> result.add(serializer.copy(row)));
        return result;
    }

    private List<InternalRow> getExpectedResult() {
        List<TableSchema> tableSchemas = schemaManager.listAll();

        List<InternalRow> expectedRow = new ArrayList<>();
        for (TableSchema schema : tableSchemas) {
            expectedRow.add(toExpectedRow(schema));
        }
        return expectedRow;
    }

    private static InternalRow toExpectedRow(TableSchema schema) {
        return GenericRow.of(
                schema.id(),
                BinaryString.fromString(toFlatJson(schema.fields())),
                BinaryString.fromString(toFlatJson(schema.partitionKeys())),
                BinaryString.fromString(toFlatJson(schema.primaryKeys())),
                BinaryString.fromString(toFlatJson(schema.options())),
                BinaryString.fromString(schema.comment()),
                Timestamp.fromLocalDateTime(
                        LocalDateTime.ofInstant(
                                Instant.ofEpochMilli(schema.timeMillis()),
                                ZoneId.systemDefault())));
    }
}
