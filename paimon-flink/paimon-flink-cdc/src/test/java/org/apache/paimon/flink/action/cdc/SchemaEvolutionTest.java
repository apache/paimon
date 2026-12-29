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

package org.apache.paimon.flink.action.cdc;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.catalog.CatalogLoader;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.flink.FlinkCatalogFactory;
import org.apache.paimon.flink.sink.cdc.CdcSchema;
import org.apache.paimon.flink.sink.cdc.UpdatedDataFieldsProcessFunction;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.FileSystemSchemaManager;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaUtils;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.TableTestBase;
import org.apache.paimon.types.BigIntType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.DecimalType;
import org.apache.paimon.types.DoubleType;
import org.apache.paimon.types.IntType;
import org.apache.paimon.types.VarCharType;

import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Used to test schema evolution related logic. */
public class SchemaEvolutionTest extends TableTestBase {

    private static List<CdcSchema> prepareData() {
        CdcSchema upSchema1 =
                CdcSchema.newBuilder()
                        .column("col_0", new VarCharType(), "test description.")
                        .column("col_1", new IntType(), "test description.")
                        .column("col_2", new IntType(), "test description.")
                        .column("col_3", new VarCharType(), "Someone's desc.")
                        .column("col_4", new VarCharType(), "Someone's desc.")
                        .column("col_5", new VarCharType(), "Someone's desc.")
                        .column("col_6", new DecimalType(), "Someone's desc.")
                        .column("col_7", new VarCharType(), "Someone's desc.")
                        .column("col_8", new VarCharType(), "Someone's desc.")
                        .column("col_9", new VarCharType(), "Someone's desc.")
                        .column("col_10", new VarCharType(), "Someone's desc.")
                        .column("col_11", new VarCharType(), "Someone's desc.")
                        .column("col_12", new DoubleType(), "Someone's desc.")
                        .column("col_13", new VarCharType(), "Someone's desc.")
                        .column("col_14", new VarCharType(), "Someone's desc.")
                        .column("col_15", new VarCharType(), "Someone's desc.")
                        .column("col_16", new VarCharType(), "Someone's desc.")
                        .column("col_17", new VarCharType(), "Someone's desc.")
                        .column("col_18", new VarCharType(), "Someone's desc.")
                        .column("col_19", new VarCharType(), "Someone's desc.")
                        .column("col_20", new VarCharType(), "Someone's desc.")
                        .build();
        CdcSchema upSchema2 =
                CdcSchema.newBuilder()
                        .column("col_0", new VarCharType(), "test description.")
                        .column("col_1", new BigIntType(), "test description.")
                        .column("col_2", new IntType(), "test description.")
                        .column("col_3", new VarCharType(), "Someone's desc.")
                        .column("col_4", new VarCharType(), "Someone's desc.")
                        .column("col_5", new VarCharType(), "Someone's desc.")
                        .column("col_6", new DecimalType(), "Someone's desc.")
                        .column("col_7", new VarCharType(), "Someone's desc.")
                        .column("col_8", new VarCharType(), "Someone's desc.")
                        .column("col_9", new VarCharType(), "Someone's desc.")
                        .column("col_10", new VarCharType(), "Someone's desc.")
                        .column("col_11", new VarCharType(), "Someone's desc.")
                        .column("col_12", new DoubleType(), "Someone's desc.")
                        .column("col_13", new VarCharType(), "Someone's desc.")
                        .column("col_14", new VarCharType(), "Someone's desc.")
                        .column("col_15", new VarCharType(), "Someone's desc.")
                        .column("col_16", new VarCharType(), "Someone's desc.")
                        .column("col_17", new VarCharType(), "Someone's desc.")
                        .column("col_18", new VarCharType(), "Someone's desc.")
                        .column("col_19", new VarCharType(), "Someone's desc.")
                        .column("col_20", new VarCharType(), "Someone's desc.")
                        .build();
        CdcSchema upSchema3 =
                CdcSchema.newBuilder()
                        .column("col_0", new VarCharType(), "test description.")
                        .column("col_1", new BigIntType(), "test description.")
                        .column("col_2", new IntType(), "test description 2.")
                        .column("col_3", new VarCharType(), "Someone's desc.")
                        .column("col_4", new VarCharType(), "Someone's desc.")
                        .column("col_5", new VarCharType(), "Someone's desc.")
                        .column("col_6", new DecimalType(), "Someone's desc.")
                        .column("col_7", new VarCharType(), "Someone's desc.")
                        .column("col_8", new VarCharType(), "Someone's desc.")
                        .column("col_9", new VarCharType(), "Someone's desc.")
                        .column("col_10", new VarCharType(), "Someone's desc.")
                        .column("col_11", new VarCharType(), "Someone's desc.")
                        .column("col_12", new DoubleType(), "Someone's desc.")
                        .column("col_13", new VarCharType(), "Someone's desc.")
                        .column("col_14", new VarCharType(), "Someone's desc.")
                        .column("col_15", new VarCharType(), "Someone's desc.")
                        .column("col_16", new VarCharType(), "Someone's desc.")
                        .column("col_17", new VarCharType(), "Someone's desc.")
                        .column("col_18", new VarCharType(), "Someone's desc.")
                        .column("col_19", new VarCharType(), "Someone's desc.")
                        .column("col_20", new VarCharType(), "Someone's desc.")
                        .build();
        CdcSchema upSchema4 =
                CdcSchema.newBuilder()
                        .column("col_0", new VarCharType(), "test description.")
                        .column("col_1", new BigIntType(), "test description.")
                        .column("col_2", new IntType(), "test description.")
                        .column("col_3_1", new VarCharType(), "Someone's desc.")
                        .column("col_4", new VarCharType(), "Someone's desc.")
                        .column("col_5", new VarCharType(), "Someone's desc.")
                        .column("col_6", new DecimalType(), "Someone's desc.")
                        .column("col_7", new VarCharType(), "Someone's desc.")
                        .column("col_8", new VarCharType(), "Someone's desc.")
                        .column("col_9", new VarCharType(), "Someone's desc.")
                        .column("col_10", new VarCharType(), "Someone's desc.")
                        .column("col_11", new VarCharType(), "Someone's desc.")
                        .column("col_12", new DoubleType(), "Someone's desc.")
                        .column("col_13", new VarCharType(), "Someone's desc.")
                        .column("col_14", new VarCharType(), "Someone's desc.")
                        .column("col_15", new VarCharType(), "Someone's desc.")
                        .column("col_16", new VarCharType(), "Someone's desc.")
                        .column("col_17", new VarCharType(), "Someone's desc.")
                        .column("col_18", new VarCharType(), "Someone's desc.")
                        .column("col_19", new VarCharType(), "Someone's desc.")
                        .column("col_20", new VarCharType(), "Someone's desc.")
                        .build();
        CdcSchema upSchema5 =
                CdcSchema.newBuilder()
                        .column("col_0", new VarCharType(), "test description.")
                        .column("col_1", new BigIntType(), "test description.")
                        .column("col_2_1", new BigIntType(), "test description 2.")
                        .column("col_3", new VarCharType(), "Someone's desc.")
                        .column("col_4", new VarCharType(), "Someone's desc.")
                        .column("col_5", new VarCharType(), "Someone's desc.")
                        .column("col_6", new DecimalType(), "Someone's desc.")
                        .column("col_7", new VarCharType(), "Someone's desc.")
                        .column("col_8", new VarCharType(), "Someone's desc.")
                        .column("col_9", new VarCharType(), "Someone's desc.")
                        .column("col_10", new VarCharType(), "Someone's desc.")
                        .column("col_11", new VarCharType(), "Someone's desc.")
                        .column("col_12", new DoubleType(), "Someone's desc.")
                        .column("col_13", new VarCharType(), "Someone's desc.")
                        .column("col_14", new VarCharType(), "Someone's desc.")
                        .column("col_15", new VarCharType(), "Someone's desc.")
                        .column("col_16", new VarCharType(), "Someone's desc.")
                        .column("col_17", new VarCharType(), "Someone's desc.")
                        .column("col_18", new VarCharType(), "Someone's desc.")
                        .column("col_19", new VarCharType(), "Someone's desc.")
                        .column("col_20", new VarCharType(), "Someone's desc.")
                        .build();
        return Arrays.asList(upSchema1, upSchema2, upSchema3, upSchema4, upSchema5);
    }

    private FileStoreTable table;
    private String tableName = "MyTable";

    @BeforeEach
    public void before() throws Exception {
        FileIO fileIO = LocalFileIO.create();
        Path tablePath = new Path(String.format("%s/%s.db/%s", warehouse, database, tableName));
        Schema schema =
                Schema.newBuilder()
                        .column("pk", DataTypes.INT())
                        .column("pt1", DataTypes.INT())
                        .column("pt2", DataTypes.INT())
                        .column("col1", DataTypes.INT())
                        .partitionKeys("pt1", "pt2")
                        .primaryKey("pk", "pt1", "pt2")
                        .option(CoreOptions.CHANGELOG_PRODUCER.key(), "input")
                        .option(CoreOptions.BUCKET.key(), "2")
                        .option(CoreOptions.SEQUENCE_FIELD.key(), "col1")
                        .build();
        TableSchema tableSchema =
                SchemaUtils.forceCommit(new FileSystemSchemaManager(fileIO, tablePath), schema);
        table = FileStoreTableFactory.create(LocalFileIO.create(), tablePath, tableSchema);
    }

    @Test
    public void testSchemaCompatibleTypeWidening() throws Exception {
        FileIO fileIO = LocalFileIO.create();
        Path tablePath =
                new Path(String.format("%s/%s.db/%s", warehouse, database, "WideningTable"));
        // Paimon table has id INT, quantity INT, name STRING.
        Schema baseSchema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("quantity", DataTypes.INT())
                        .column("name", DataTypes.STRING())
                        .primaryKey("id")
                        .build();
        TableSchema tableSchema =
                SchemaUtils.forceCommit(new FileSystemSchemaManager(fileIO, tablePath), baseSchema);

        // Paimon INT, source BIGINT: Paimon can evolve INT -> BIGINT, compatible.
        List<DataField> bigintFields =
                Arrays.asList(
                        new DataField(0, "id", DataTypes.INT()),
                        new DataField(1, "quantity", DataTypes.BIGINT()));
        assertTrue(CdcActionCommonUtils.schemaCompatible(tableSchema, bigintFields));

        // Paimon INT, source SMALLINT: source fits in Paimon INT as-is, compatible.
        List<DataField> smallintFields =
                Arrays.asList(
                        new DataField(0, "id", DataTypes.INT()),
                        new DataField(1, "quantity", DataTypes.SMALLINT()));
        assertTrue(CdcActionCommonUtils.schemaCompatible(tableSchema, smallintFields));

        // Paimon STRING, source VARCHAR(20): source fits in Paimon STRING, compatible.
        List<DataField> varcharFields =
                Arrays.asList(
                        new DataField(0, "id", DataTypes.INT()),
                        new DataField(1, "name", new VarCharType(true, 20)));
        assertTrue(CdcActionCommonUtils.schemaCompatible(tableSchema, varcharFields));

        // Paimon INT, source STRING: incompatible type families.
        List<DataField> incompatibleFields =
                Arrays.asList(
                        new DataField(0, "id", DataTypes.INT()),
                        new DataField(1, "quantity", DataTypes.STRING()));
        assertFalse(CdcActionCommonUtils.schemaCompatible(tableSchema, incompatibleFields));
    }

    @Test
    public void testSchemaCompatibleWithAllowNonStringToString() throws Exception {
        FileIO fileIO = LocalFileIO.create();
        Path tablePath =
                new Path(
                        String.format(
                                "%s/%s.db/%s", warehouse, database, "AllowNonStringToStringTable"));
        Schema baseSchema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("pt", DataTypes.INT())
                        .column("int_col", DataTypes.INT())
                        .column("str_col", DataTypes.STRING())
                        .column("narrow_str", DataTypes.VARCHAR(2))
                        .column("wide_str", DataTypes.VARCHAR(11))
                        .column("arr_col", DataTypes.ARRAY(DataTypes.BIGINT()))
                        .partitionKeys("pt")
                        .primaryKey("id", "pt")
                        .build();
        TableSchema tableSchema =
                SchemaUtils.forceCommit(new FileSystemSchemaManager(fileIO, tablePath), baseSchema);
        TypeMapping allow =
                new TypeMapping(
                        Collections.singleton(
                                TypeMapping.TypeMappingMode.ALLOW_NON_STRING_TO_STRING));

        // Pre-created STRING/VARCHAR(11) with source INT: allowed only when enabled.
        List<DataField> sourceInt =
                Arrays.asList(
                        new DataField(0, "id", DataTypes.INT()),
                        new DataField(1, "pt", DataTypes.INT()),
                        new DataField(2, "str_col", DataTypes.INT()),
                        new DataField(3, "wide_str", DataTypes.INT()));
        assertFalse(CdcActionCommonUtils.schemaCompatible(tableSchema, sourceInt));
        assertFalse(CdcActionCommonUtils.schemaCompatible(tableSchema, sourceInt, null));
        assertTrue(CdcActionCommonUtils.schemaCompatible(tableSchema, sourceInt, allow));

        // Narrow VARCHAR(2) is rejected in both directions to avoid write failure or truncation.
        assertFalse(
                CdcActionCommonUtils.schemaCompatible(
                        tableSchema,
                        Collections.singletonList(new DataField(0, "narrow_str", DataTypes.INT())),
                        allow));
        assertFalse(
                CdcActionCommonUtils.schemaCompatible(
                        tableSchema,
                        Collections.singletonList(
                                new DataField(0, "int_col", DataTypes.VARCHAR(2))),
                        allow));

        // Non-key INT -> STRING widening: allowed only when enabled.
        List<DataField> sourceString =
                Collections.singletonList(new DataField(0, "int_col", DataTypes.STRING()));
        assertFalse(
                CdcActionCommonUtils.schemaCompatible(
                        tableSchema, sourceString, TypeMapping.defaultMapping()));
        assertTrue(CdcActionCommonUtils.schemaCompatible(tableSchema, sourceString, allow));

        // Existing nested nullable compatibility (ARRAY<BIGINT> NULL vs ARRAY<INT> NOT NULL).
        assertTrue(
                CdcActionCommonUtils.schemaCompatible(
                        tableSchema,
                        Collections.singletonList(
                                new DataField(
                                        0,
                                        "arr_col",
                                        DataTypes.ARRAY(DataTypes.INT()).notNull()))));

        // Primary key and partition key type changes are rejected at startup.
        assertFalse(
                CdcActionCommonUtils.schemaCompatible(
                        tableSchema,
                        Collections.singletonList(new DataField(0, "id", DataTypes.STRING())),
                        allow));
        assertFalse(
                CdcActionCommonUtils.schemaCompatible(
                        tableSchema,
                        Collections.singletonList(new DataField(0, "pt", DataTypes.STRING())),
                        allow));

        // Incompatible non-string types remain rejected.
        List<DataField> incompatibleDate =
                Collections.singletonList(new DataField(0, "int_col", DataTypes.DATE()));
        assertFalse(CdcActionCommonUtils.schemaCompatible(tableSchema, incompatibleDate, allow));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        CdcActionCommonUtils.assertSchemaCompatible(
                                tableSchema, incompatibleDate, allow));
    }

    @Test
    public void testSchemaEvolution() throws Exception {
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        DataStream<CdcSchema> upDataFieldStream = env.fromCollection(prepareData());
        Options options = new Options();
        options.set("warehouse", tempPath.toString());
        final CatalogLoader catalogLoader = () -> FlinkCatalogFactory.createPaimonCatalog(options);
        Identifier identifier = Identifier.create(database, tableName);
        DataStream<Void> schemaChangeProcessFunction =
                upDataFieldStream
                        .process(
                                new UpdatedDataFieldsProcessFunction(
                                        new FileSystemSchemaManager(
                                                table.fileIO(), table.location()),
                                        identifier,
                                        catalogLoader,
                                        TypeMapping.defaultMapping()))
                        .name("Schema Evolution");
        schemaChangeProcessFunction.getTransformation().setParallelism(1);
        schemaChangeProcessFunction.getTransformation().setMaxParallelism(1);
        env.execute();
    }
}
