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

package org.apache.paimon.flink.action;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.data.BlobDescriptor;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.flink.dataevolution.DataEvolutionPartialWriteOperator;
import org.apache.paimon.flink.sink.Committable;
import org.apache.paimon.flink.sink.CommittableTypeInfo;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.manifest.IndexManifestEntry;
import org.apache.paimon.table.BlobDescriptorReaderFactory;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.SpecialFields;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.types.RowType;

import org.apache.flink.api.common.ExecutionConfig;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.streaming.util.OneInputStreamOperatorTestHarness;
import org.apache.flink.table.functions.ScalarFunction;
import org.apache.flink.table.planner.factories.TestValuesTableFactory;
import org.apache.flink.types.Row;
import org.apache.flink.util.CloseableIterator;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Stream;

import static org.apache.flink.table.planner.factories.TestValuesTableFactory.changelogRow;
import static org.apache.paimon.CoreOptions.DATA_EVOLUTION_ENABLED;
import static org.apache.paimon.CoreOptions.ROW_TRACKING_ENABLED;
import static org.apache.paimon.flink.util.ReadWriteTableTestUtil.bEnv;
import static org.apache.paimon.flink.util.ReadWriteTableTestUtil.buildDdl;
import static org.apache.paimon.flink.util.ReadWriteTableTestUtil.init;
import static org.apache.paimon.flink.util.ReadWriteTableTestUtil.insertInto;
import static org.apache.paimon.flink.util.ReadWriteTableTestUtil.sEnv;
import static org.apache.paimon.flink.util.ReadWriteTableTestUtil.testBatchRead;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** ITCase for {@link DataEvolutionMergeIntoAction}. */
public class DataEvolutionMergeIntoActionITCase extends ActionITCaseBase {

    private static final Logger LOG =
            LoggerFactory.getLogger(DataEvolutionMergeIntoActionITCase.class);

    private static Stream<Arguments> testArguments() {
        return Stream.of(
                Arguments.of(true, "action"),
                Arguments.of(false, "action"),
                Arguments.of(true, "procedure"),
                Arguments.of(false, "procedure"));
    }

    @BeforeEach
    public void setup() throws Exception {
        init(warehouse);

        prepareTargetTable();

        prepareSourceTable();
    }

    @ParameterizedTest(name = "use default db = {0}, invoker - {1}")
    @MethodSource("testArguments")
    public void testUpdateSingleColumn(boolean inDefault, String invoker) throws Exception {
        String targetDb = inDefault ? database : "test_db";
        if (!inDefault) {
            // create target table in a new database
            sEnv.executeSql("DROP TABLE T");
            sEnv.executeSql("CREATE DATABASE test_db");
            sEnv.executeSql("USE test_db");
            bEnv.executeSql("USE test_db");
            prepareTargetTable();
        }

        List<Row> expected =
                Arrays.asList(
                        changelogRow("+I", 1, "new_name1"),
                        changelogRow("+I", 2, "name2"),
                        changelogRow("+I", 3, "name3"),
                        changelogRow("+I", 7, "new_name7"),
                        changelogRow("+I", 8, "name8"),
                        changelogRow("+I", 11, "new_name11"),
                        changelogRow("+I", 15, null),
                        changelogRow("+I", 18, "new_name18"));

        if (invoker.equals("action")) {
            DataEvolutionMergeIntoActionBuilder builder =
                    builder(warehouse, targetDb, "T")
                            .withMergeCondition("T.id=S.id")
                            .withMatchedUpdateSet("T.name=S.name")
                            .withSourceTable("S")
                            .withSinkParallelism(2);

            builder.build().run();
        } else {
            String procedureStatement =
                    String.format(
                            "CALL sys.data_evolution_merge_into('%s.T', '', '', 'S', 'T.id=S.id', 'name=S.name', 2)",
                            targetDb);

            executeSQL(procedureStatement, false, true);
        }

        testBatchRead("SELECT id, name FROM T where id in (1, 2, 3, 7, 8, 11, 15, 18)", expected);
    }

    @ParameterizedTest(name = "use default db = {0}, invoker - {1}")
    @MethodSource("testArguments")
    public void testUpdateMultipleColumns(boolean inDefault, String invoker) throws Exception {
        String targetDb = inDefault ? database : "test_db";
        if (!inDefault) {
            // create target table in a new database
            sEnv.executeSql("DROP TABLE T");
            sEnv.executeSql("CREATE DATABASE test_db");
            sEnv.executeSql("USE test_db");
            bEnv.executeSql("USE test_db");
            prepareTargetTable();
        }

        List<Row> expected =
                Arrays.asList(
                        changelogRow("+I", 1, "new_name1", 100.1),
                        changelogRow("+I", 2, "name2", 0.2),
                        changelogRow("+I", 3, "name3", 0.3),
                        changelogRow("+I", 7, "new_name7", null),
                        changelogRow("+I", 8, "name8", 0.8),
                        changelogRow("+I", 11, "new_name11", 101.1),
                        changelogRow("+I", 15, null, 101.1),
                        changelogRow("+I", 18, "new_name18", 101.8));

        if (invoker.equals("action")) {
            DataEvolutionMergeIntoActionBuilder builder =
                    builder(warehouse, targetDb, "T")
                            .withMergeCondition("T.id=S.id")
                            .withMatchedUpdateSet("T.value=S.`value`,T.name=S.name")
                            .withSourceTable("S")
                            .withSinkParallelism(2);

            builder.build().run();
        } else {
            String procedureStatement =
                    String.format(
                            "CALL sys.data_evolution_merge_into('%s.T', '', '', 'S', 'T.id=S.id', 'name=S.name,value=S.`value`', 2)",
                            targetDb);

            executeSQL(procedureStatement, false, true);
        }

        testBatchRead(
                "SELECT id, name, `value` FROM T where id in (1, 2, 3, 7, 8, 11, 15, 18)",
                expected);
    }

    @ParameterizedTest(name = "use default db = {0}, invoker - {1}")
    @MethodSource("testArguments")
    public void testSetLiterals(boolean inDefault, String invoker) throws Exception {
        String targetDb = inDefault ? database : "test_db";
        if (!inDefault) {
            // create target table in a new database
            sEnv.executeSql("DROP TABLE T");
            sEnv.executeSql("CREATE DATABASE test_db");
            sEnv.executeSql("USE test_db");
            bEnv.executeSql("USE test_db");
            prepareTargetTable();
        }

        List<Row> expected =
                Arrays.asList(
                        changelogRow("+I", 1, "testName", 0.0),
                        changelogRow("+I", 2, "name2", 0.2),
                        changelogRow("+I", 3, "name3", 0.3),
                        changelogRow("+I", 7, "testName", 0.0),
                        changelogRow("+I", 8, "name8", 0.8),
                        changelogRow("+I", 11, "testName", 0.0),
                        changelogRow("+I", 15, "testName", 0.0),
                        changelogRow("+I", 18, "testName", 0.0));

        if (invoker.equals("action")) {
            DataEvolutionMergeIntoActionBuilder builder =
                    builder(warehouse, targetDb, "T")
                            .withMergeCondition("T.id=S.id")
                            .withMatchedUpdateSet("T.name='testName',T.value=CAST(0.0 as DOUBLE)")
                            .withSourceTable("S")
                            .withSinkParallelism(2);

            builder.build().run();
        } else {
            String procedureStatement =
                    String.format(
                            "CALL sys.data_evolution_merge_into('%s.T', '', '', 'S', 'T.id=S.id', 'name=''testName'',value=CAST(0.0 as DOUBLE)', 2)",
                            targetDb);

            executeSQL(procedureStatement, false, true);
        }

        testBatchRead(
                "SELECT id, name, `value` FROM T where id in (1, 2, 3, 7, 8, 11, 15, 18)",
                expected);
    }

    @ParameterizedTest(name = "use default db = {0}, invoker - {1}")
    @MethodSource("testArguments")
    public void testUpdatePartitionColumnThrowsError(boolean inDefault, String invoker)
            throws Exception {
        Throwable t;
        if (invoker.equals("action")) {
            DataEvolutionMergeIntoActionBuilder builder =
                    builder(warehouse, database, "T")
                            .withMergeCondition("T.id=S.id")
                            .withMatchedUpdateSet("T.dt=S.id")
                            .withSourceTable("S")
                            .withSinkParallelism(2);
            t = Assertions.assertThrows(IllegalStateException.class, () -> builder.build().run());
            Assertions.assertTrue(
                    t.getMessage().startsWith("User should not update partition columns:"));
        } else {
            String procedureStatement =
                    "CALL sys.data_evolution_merge_into('default.T', '', '', 'S', 'T.id=S.id', 'dt=S.id', 2)";
            t =
                    Assertions.assertThrows(
                            Exception.class, () -> executeSQL(procedureStatement, false, true));
            org.assertj.core.api.Assertions.assertThat(t)
                    .hasRootCauseInstanceOf(IllegalStateException.class)
                    .message()
                    .contains("User should not update partition columns:");
        }
    }

    @ParameterizedTest(name = "use default db = {0}, invoker - {1}")
    @MethodSource("testArguments")
    public void testOneToManyUpdate(boolean inDefault, String invoker) throws Exception {
        // A single row in the target table may map to multiple rows in the source table.
        // For example:
        // In target table we have: (id=1, value='val', _ROW_ID=0)
        // In source table we have: (id=1, value='val1'), (id=1, value='val2')
        // If we execute MERGE INTO T SET T.`value`=S.`VALUE` ON T.id=S.id
        // There would be 2 rows with the same _ROW_ID but different new values:
        // (id=1, value='val1', _ROW_ID=0) and (id=1, value='val2', _ROW_ID=0)
        // At that case, we will choose a random row as the final result
        insertInto("S", "(1, 'dup_new_name1', 200.1)");

        String targetDb = inDefault ? database : "test_db";
        if (!inDefault) {
            // create target table in a new database
            sEnv.executeSql("DROP TABLE T");
            sEnv.executeSql("CREATE DATABASE test_db");
            sEnv.executeSql("USE test_db");
            bEnv.executeSql("USE test_db");
            prepareTargetTable();
        }

        // First validate results except of id=1 row.
        List<Row> expected =
                Arrays.asList(
                        changelogRow("+I", 2, "name2", 0.2),
                        changelogRow("+I", 3, "name3", 0.3),
                        changelogRow("+I", 7, "new_name7", null),
                        changelogRow("+I", 8, "name8", 0.8),
                        changelogRow("+I", 11, "new_name11", 101.1),
                        changelogRow("+I", 15, null, 101.1),
                        changelogRow("+I", 18, "new_name18", 101.8));

        if (invoker.equals("action")) {
            DataEvolutionMergeIntoActionBuilder builder =
                    builder(warehouse, targetDb, "T")
                            .withMergeCondition("T.id=S.id")
                            .withMatchedUpdateSet("T.name=S.name,T.value=S.`value`")
                            .withSourceTable("S")
                            .withSinkParallelism(2);

            builder.build().run();
        } else {
            String procedureStatement =
                    String.format(
                            "CALL sys.data_evolution_merge_into('%s.T', '', '', 'S', 'T.id=S.id', 'name=S.name,value=S.`value`', 2)",
                            targetDb);

            executeSQL(procedureStatement, false, true);
        }

        testBatchRead(
                "SELECT id, name, `value` FROM T where id in (2, 3, 7, 8, 11, 15, 18)", expected);

        // then validate id=1 row
        List<Row> possibleRows =
                Arrays.asList(
                        changelogRow("+I", 1, "dup_new_name1", 200.1),
                        changelogRow("+I", 1, "new_name1", 100.1));
        boolean passed = false;
        for (Row row : possibleRows) {
            try {
                testBatchRead(
                        "SELECT id, name, `value` FROM T where id = 1",
                        Collections.singletonList(row));
                passed = true;
                break;
            } catch (Throwable e) {
                // error happens, just log it.
                LOG.info("Error happens in testing one-to-many merge into.", e);
            }
        }

        Assertions.assertTrue(
                passed,
                "one-to-many merge into test fails, please check log for more information.");
    }

    @ParameterizedTest(name = "use default db = {0}, invoker - {1}")
    @MethodSource("testArguments")
    public void testAlias(boolean inDefault, String invoker) throws Exception {
        String targetDb = inDefault ? database : "test_db";
        if (!inDefault) {
            // create target table in a new database
            sEnv.executeSql("DROP TABLE T");
            sEnv.executeSql("CREATE DATABASE test_db");
            sEnv.executeSql("USE test_db");
            bEnv.executeSql("USE test_db");
            prepareTargetTable();
        }

        List<Row> expected =
                Arrays.asList(
                        changelogRow("+I", 1, "new_name1", 100.1),
                        changelogRow("+I", 2, "name2", 0.2),
                        changelogRow("+I", 3, "name3", 0.3),
                        changelogRow("+I", 7, "new_name7", null),
                        changelogRow("+I", 8, "name8", 0.8),
                        changelogRow("+I", 11, "new_name11", 101.1),
                        changelogRow("+I", 15, null, 101.1),
                        changelogRow("+I", 18, "new_name18", 101.8));

        if (invoker.equals("action")) {
            DataEvolutionMergeIntoActionBuilder builder =
                    builder(warehouse, targetDb, "T")
                            .withMergeCondition("TempT.id=S.id")
                            .withMatchedUpdateSet("TempT.name=S.name,TempT.value=S.`value`")
                            .withSourceTable("S")
                            .withTargetAlias("TempT")
                            .withSinkParallelism(2);

            builder.build().run();
        } else {
            String procedureStatement =
                    String.format(
                            "CALL sys.data_evolution_merge_into('%s.T', 'TempT', '', 'S', 'TempT.id=S.id', 'name=S.name,value=S.`value`', 2)",
                            targetDb);

            executeSQL(procedureStatement, false, true);
        }

        testBatchRead(
                "SELECT id, name, `value` FROM T where id in (1, 2, 3, 7, 8, 11, 15, 18)",
                expected);
    }

    @ParameterizedTest(name = "use default db = {0}, invoker - {1}")
    @MethodSource("testArguments")
    public void testSqls(boolean inDefault, String invoker) throws Exception {
        String targetDb = inDefault ? database : "test_db";
        if (!inDefault) {
            // create target table in a new database
            sEnv.executeSql("DROP TABLE T");
            sEnv.executeSql("CREATE DATABASE test_db");
            sEnv.executeSql("USE test_db");
            bEnv.executeSql("USE test_db");
            prepareTargetTable();
        }

        List<Row> expected =
                Arrays.asList(
                        changelogRow("+I", 1, "new_name1", 100.1),
                        changelogRow("+I", 2, "name2", 0.2),
                        changelogRow("+I", 3, "name3", 0.3),
                        changelogRow("+I", 7, "new_name7", null),
                        changelogRow("+I", 8, "name8", 0.8),
                        changelogRow("+I", 11, "new_name11", 101.1),
                        changelogRow("+I", 15, null, 101.1),
                        changelogRow("+I", 18, "new_name18", 101.8));

        if (invoker.equals("action")) {
            DataEvolutionMergeIntoActionBuilder builder =
                    builder(warehouse, targetDb, "T")
                            .withMergeCondition("TempT.id=SS.id")
                            .withMatchedUpdateSet("TempT.name=SS.name,TempT.value=SS.`value`")
                            .withSourceTable("SS")
                            .withTargetAlias("TempT")
                            .withSourceSqls(
                                    "CREATE TEMPORARY VIEW SS AS SELECT id, name, `value` FROM S")
                            .withSinkParallelism(2);

            builder.build().run();
        } else {
            String procedureStatement =
                    String.format(
                            "CALL sys.data_evolution_merge_into('%s.T', 'TempT', 'CREATE TEMPORARY VIEW SS AS SELECT id, name, `value` FROM S',"
                                    + " 'SS', 'TempT.id=SS.id', 'name=SS.name,value=SS.`value`', 2)",
                            targetDb);

            executeSQL(procedureStatement, false, true);
        }

        testBatchRead(
                "SELECT id, name, `value` FROM T where id in (1, 2, 3, 7, 8, 11, 15, 18)",
                expected);
    }

    @ParameterizedTest(name = "use default db = {0}, invoker - {1}")
    @MethodSource("testArguments")
    public void testRowIdColumnContainedInSource(boolean inDefault, String invoker)
            throws Exception {
        String targetDb = inDefault ? database : "test_db";
        if (!inDefault) {
            // create target table in a new database
            sEnv.executeSql("DROP TABLE T");
            sEnv.executeSql("CREATE DATABASE test_db");
            sEnv.executeSql("USE test_db");
            bEnv.executeSql("USE test_db");
            prepareTargetTable();
        }

        List<Row> expected =
                Arrays.asList(
                        changelogRow("+I", 2, "new_name1", 100.1),
                        changelogRow("+I", 3, "name3", 0.3),
                        changelogRow("+I", 4, "name4", 0.4),
                        changelogRow("+I", 8, "new_name7", null),
                        changelogRow("+I", 9, "name9", 0.9),
                        changelogRow("+I", 12, "new_name11", 101.1),
                        changelogRow("+I", 16, null, 101.1),
                        changelogRow("+I", 19, "new_name18", 101.8));

        if (invoker.equals("action")) {
            DataEvolutionMergeIntoActionBuilder builder =
                    builder(warehouse, targetDb, "T")
                            .withMergeCondition("T._ROW_ID=S.id")
                            .withMatchedUpdateSet("T.name=S.name,T.value=S.`value`")
                            .withSourceTable("S")
                            .withSinkParallelism(2);

            builder.build().run();
        } else {
            String procedureStatement =
                    String.format(
                            "CALL sys.data_evolution_merge_into('%s.T', '', '', 'S', 'T._ROW_ID=S.id', 'name=S.name,value=S.`value`', 2)",
                            targetDb);

            executeSQL(procedureStatement, false, true);
        }

        testBatchRead(
                "SELECT id, name, `value` FROM T$row_tracking where _ROW_ID in (1, 2, 3, 7, 8, 11, 15, 18)",
                expected);
    }

    @ParameterizedTest(name = "use default db = {0}, invoker - {1}")
    @MethodSource("testArguments")
    public void testSelfMerge(boolean inDefault, String invoker) throws Exception {
        String targetDb = inDefault ? database : "test_db";
        if (!inDefault) {
            // create target table in a new database
            sEnv.executeSql("DROP TABLE T");
            sEnv.executeSql("CREATE DATABASE test_db");
            sEnv.executeSql("USE test_db");
            bEnv.executeSql("USE test_db");
            prepareTargetTable();
        }

        List<Row> expected =
                Arrays.asList(
                        changelogRow("+I", 2, "name2_test_udf"),
                        changelogRow("+I", 3, "name3_test_udf"),
                        changelogRow("+I", 4, "name4_test_udf"),
                        changelogRow("+I", 8, "name8_test_udf"),
                        changelogRow("+I", 9, "name9_test_udf"),
                        changelogRow("+I", 12, "name12_test_udf"),
                        changelogRow("+I", 16, "name16_test_udf"),
                        changelogRow("+I", 19, "name19_test_udf"));

        String udfName =
                "org.apache.paimon.flink.action.DataEvolutionMergeIntoActionITCase$StringConcatUdf";
        String createFuncSql = "CREATE TEMPORARY FUNCTION concat_string AS";
        String createViewSql =
                String.format(
                        "CREATE TEMPORARY VIEW SS AS SELECT _ROW_ID, concat_string(name) AS name FROM `%s`.`T$row_tracking`",
                        targetDb);
        if (invoker.equals("action")) {
            DataEvolutionMergeIntoActionBuilder builder =
                    builder(warehouse, targetDb, "T")
                            .withMergeCondition("TempT._ROW_ID=SS._ROW_ID")
                            .withMatchedUpdateSet("TempT.name=SS.name")
                            .withSourceTable("SS")
                            .withTargetAlias("TempT")
                            .withSourceSqls(
                                    String.format("%s '%s'", createFuncSql, udfName), createViewSql)
                            .withSinkParallelism(2);

            builder.build().run();
        } else {
            String procedureStatement =
                    String.format(
                            "CALL sys.data_evolution_merge_into('%s.T', 'TempT', '%s',"
                                    + " 'SS', 'TempT._ROW_ID=SS._ROW_ID', 'name=SS.name', 2)",
                            targetDb,
                            String.format("%s ''%s''", createFuncSql, udfName)
                                    + ";"
                                    + createViewSql);

            executeSQL(procedureStatement, false, true);
        }

        testBatchRead(
                "SELECT id, name FROM T$row_tracking where _ROW_ID in (1, 2, 3, 7, 8, 11, 15, 18)",
                expected);
    }

    @Test
    public void testUpdateAction() throws Exception {

        // create index on 01-22 partition
        executeSQL(
                "CALL sys.create_global_index(`table` => 'default.T', index_column => 'id', index_type => 'btree')",
                false,
                true);

        assertTrue(indexFileExists("T"));

        // 1. update indexed columns should throw an error by default
        assertThatThrownBy(
                        () ->
                                executeSQL(
                                        String.format(
                                                "CALL sys.data_evolution_merge_into('%s.T', '', '', 'S', 'T._ROW_ID=S.id', 'name=S.name,id=1', 2)",
                                                database),
                                        false,
                                        true))
                .rootCause()
                .hasMessageContaining(
                        "MergeInto: update columns contain globally indexed columns, not supported now.");

        // 2. IGNORE should allow the update and leave the index unchanged
        executeSQL(
                "ALTER TABLE T SET ('global-index.column-update-action' = 'IGNORE')", false, true);

        assertDoesNotThrow(
                () ->
                        executeSQL(
                                String.format(
                                        "CALL sys.data_evolution_merge_into('%s.T', '', '', 'S', 'T._ROW_ID=S.id', 'name=S.name,id=1', 2)",
                                        database),
                                false,
                                true));

        assertTrue(indexFileExists("T"));

        insertInto(
                "T",
                "(31, 'name31', 3.1, '01-23')",
                "(32, 'name32', 3.2, '01-23')",
                "(33, 'name33', 3.3, '01-23')",
                "(34, 'name34', 3.4, '01-23')",
                "(35, 'name35', 3.5, '01-23')",
                "(36, 'name36', 3.6, '01-23')",
                "(37, 'name37', 3.7, '01-23')",
                "(38, 'name38', 3.8, '01-23')",
                "(39, 'name39', 3.9, '01-23')",
                "(40, 'name30', 3.0, '01-23')");

        insertInto("S", "(35, 'new_name25', 125.1)");

        // 3. updating unindexed partitions is not affected
        assertDoesNotThrow(
                () ->
                        executeSQL(
                                String.format(
                                        "CALL sys.data_evolution_merge_into('%s.T', 'TempT', "
                                                + "'CREATE TEMPORARY VIEW SS AS SELECT id, name, `value` FROM S WHERE id > 20',"
                                                + " 'SS', 'TempT.id=SS.id', 'id=SS.id,value=SS.`value`', 2)",
                                        database),
                                false,
                                true));

        // 4. alter table's UpdateAction option to DROP_INDEX
        executeSQL(
                "ALTER TABLE T SET ('global-index.column-update-action' = 'DROP_PARTITION_INDEX')",
                false,
                true);

        assertDoesNotThrow(
                () ->
                        executeSQL(
                                String.format(
                                        "CALL sys.data_evolution_merge_into('%s.T', '', '', 'S', 'T._ROW_ID=S.id', 'name=S.name,id=1', 2)",
                                        database),
                                false,
                                true));

        assertFalse(indexFileExists("T"));
    }

    @Test
    public void testMergeUnindexedRowWithFastSearchMode() throws Exception {
        executeSQL(
                "CALL sys.create_global_index(`table` => 'default.T', "
                        + "index_column => 'name', index_type => 'btree')",
                false,
                true);
        insertInto("T", "(21, 'new', 2.1, '01-22')");
        executeSQL("ALTER TABLE T SET ('scalar-index.search-mode' = 'fast')", false, true);

        builder(warehouse, database, "T")
                .withMergeCondition("T.name = 'new' AND S.id = 21")
                .withMatchedUpdateSet("T.value = S.`value`")
                .withSourceTable("S")
                .withSinkParallelism(1)
                .build()
                .run();

        testBatchRead(
                "SELECT id, name, `value` FROM T WHERE id = 21",
                Collections.singletonList(changelogRow("+I", 21, "new", 102.1)));
    }

    private boolean indexFileExists(String tableName) throws Exception {
        FileStoreTable table = getFileStoreTable(tableName);

        List<IndexManifestEntry> entries = table.store().newIndexFileHandler().scan("btree");

        return !entries.isEmpty();
    }

    @Test
    public void mergeConditionParserTest() throws Exception {
        // 1. test rewrite table names
        // basic rewrite
        String mergeCondition = "T.id = S.id";
        DataEvolutionMergeIntoAction.MergeConditionParser parser = createParser(mergeCondition);
        assertEquals("`RT`.`id` = `S`.`id`", parser.rewriteSqlNode("T", "RT").toString());

        // should recognize quotes
        mergeCondition = "T.id = s.id AND T.pt = s.pt";
        parser = createParser(mergeCondition);
        assertEquals(
                "`RT`.`id` = `s`.`id` AND `RT`.`pt` = `s`.`pt`",
                parser.rewriteSqlNode("T", "RT").toString());

        // should not rewrite column names
        mergeCondition = "`T`.id = `T1`.`T` and T.`T.T` = S.a";
        parser = createParser(mergeCondition);
        assertEquals(
                "`RT`.`id` = `T1`.`T` AND `RT`.`T.T` = `S`.`a`",
                parser.rewriteSqlNode("T", "RT").toString());

        // should not rewrite literals
        mergeCondition = "T.id = S.id AND S.str_col = 'T.id' AND T.`value` = 1";
        parser = createParser(mergeCondition);
        assertEquals(
                "`RT`.`id` = `S`.`id` AND `S`.`str_col` = 'T.id' AND `RT`.`value` = 1",
                parser.rewriteSqlNode("T", "RT").toString());

        // 2. test extract row id condition
        Optional<String> rowIdColumn;

        mergeCondition = "T._ROW_ID = S.id";
        parser = createParser(mergeCondition);
        rowIdColumn = parser.extractRowIdFieldFromSource("T");
        assertTrue(rowIdColumn.isPresent());
        assertEquals("id", rowIdColumn.get());

        mergeCondition = "S.id = T._ROW_ID";
        parser = createParser(mergeCondition);
        rowIdColumn = parser.extractRowIdFieldFromSource("T");
        assertTrue(rowIdColumn.isPresent());
        assertEquals("id", rowIdColumn.get());

        // target table not matches
        mergeCondition = "S.id = T._ROW_ID";
        parser = createParser(mergeCondition);
        rowIdColumn = parser.extractRowIdFieldFromSource("S");
        assertFalse(rowIdColumn.isPresent());

        // for simplicity, compounded condition is not considered now.
        mergeCondition = "S.id = T._ROW_ID AND T.id = 1";
        parser = createParser(mergeCondition);
        rowIdColumn = parser.extractRowIdFieldFromSource("T");
        assertFalse(rowIdColumn.isPresent());
    }

    private DataEvolutionMergeIntoAction.MergeConditionParser createParser(String mergeCondition)
            throws Exception {
        return new DataEvolutionMergeIntoAction.MergeConditionParser(mergeCondition);
    }

    @Test
    public void testUpdateRawBlobColumn() throws Exception {
        sEnv.executeSql(
                buildDdl(
                        "RAW_BLOB_T",
                        Arrays.asList("id INT", "name STRING", "picture BYTES"),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        new HashMap<String, String>() {
                            {
                                put(ROW_TRACKING_ENABLED.key(), "true");
                                put(DATA_EVOLUTION_ENABLED.key(), "true");
                                put("blob-field", "picture");
                            }
                        }));
        insertInto(
                "RAW_BLOB_T",
                "(1, 'name1', X'48656C6C6F')",
                "(2, 'name2', X'5945')",
                "(3, 'name3', X'414243')");

        sEnv.executeSql(
                buildDdl(
                        "RAW_BLOB_S",
                        Arrays.asList("id INT", "name STRING", "picture BYTES"),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        Collections.emptyMap()));
        insertInto("RAW_BLOB_S", "(1, 'updated_name1', X'4E4557')");

        builder(warehouse, database, "RAW_BLOB_T")
                .withMergeCondition("RAW_BLOB_T.id=RAW_BLOB_S.id")
                .withMatchedUpdateSet(
                        "RAW_BLOB_T.name=RAW_BLOB_S.name, RAW_BLOB_T.picture=RAW_BLOB_S.picture")
                .withSourceTable("RAW_BLOB_S")
                .withSinkParallelism(1)
                .build()
                .run();

        testBatchRead(
                "SELECT id, name, picture FROM RAW_BLOB_T ORDER BY id",
                Arrays.asList(
                        changelogRow("+I", 1, "updated_name1", new byte[] {78, 69, 87}),
                        changelogRow("+I", 2, "name2", new byte[] {89, 69}),
                        changelogRow("+I", 3, "name3", new byte[] {65, 66, 67})));
    }

    @Test
    public void testUpdateRawBlobColumnToNull() throws Exception {
        sEnv.executeSql(
                buildDdl(
                        "RAW_BLOB_NULL_T",
                        Arrays.asList("id INT", "picture BYTES"),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        new HashMap<String, String>() {
                            {
                                put(ROW_TRACKING_ENABLED.key(), "true");
                                put(DATA_EVOLUTION_ENABLED.key(), "true");
                                put("blob-field", "picture");
                            }
                        }));
        insertInto("RAW_BLOB_NULL_T", "(1, X'48656C6C6F')", "(2, X'5945')");

        sEnv.executeSql(
                buildDdl(
                        "RAW_BLOB_NULL_S",
                        Arrays.asList("id INT", "picture BYTES"),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        Collections.emptyMap()));
        insertInto("RAW_BLOB_NULL_S", "(1, CAST(NULL AS BYTES))");

        builder(warehouse, database, "RAW_BLOB_NULL_T")
                .withMergeCondition("RAW_BLOB_NULL_T.id=RAW_BLOB_NULL_S.id")
                .withMatchedUpdateSet("RAW_BLOB_NULL_T.picture=RAW_BLOB_NULL_S.picture")
                .withSourceTable("RAW_BLOB_NULL_S")
                .withSinkParallelism(1)
                .build()
                .run();

        testBatchRead(
                "SELECT id, picture FROM RAW_BLOB_NULL_T ORDER BY id",
                Arrays.asList(
                        changelogRow("+I", 1, null), changelogRow("+I", 2, new byte[] {89, 69})));
    }

    @Test
    public void testUpdateRawArrayBlobColumn() throws Exception {
        sEnv.executeSql(
                buildDdl(
                        "RAW_ARRAY_BLOB_T",
                        Arrays.asList("id INT", "pictures ARRAY<BYTES>"),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        new HashMap<String, String>() {
                            {
                                put(ROW_TRACKING_ENABLED.key(), "true");
                                put(DATA_EVOLUTION_ENABLED.key(), "true");
                                put("blob-field", "pictures");
                            }
                        }));
        String targetDataId =
                TestValuesTableFactory.registerData(
                        Arrays.asList(
                                Row.of(1, new byte[][] {new byte[] {72, 101, 108, 108, 111}}),
                                Row.of(2, new byte[][] {new byte[] {65, 66, 67}}),
                                Row.of(3, null)));
        sEnv.executeSql(
                        String.format(
                                "CREATE TEMPORARY TABLE RAW_ARRAY_BLOB_TARGET_SOURCE "
                                        + "(id INT, pictures ARRAY<BYTES>) "
                                        + "WITH ('connector'='values', 'bounded'='true', 'data-id'='%s')",
                                targetDataId))
                .await();
        sEnv.executeSql(
                        "INSERT INTO RAW_ARRAY_BLOB_T "
                                + "SELECT * FROM RAW_ARRAY_BLOB_TARGET_SOURCE")
                .await();

        sEnv.executeSql(
                buildDdl(
                        "RAW_ARRAY_BLOB_S",
                        Arrays.asList("id INT", "pictures ARRAY<BYTES>"),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        Collections.emptyMap()));
        String sourceDataId =
                TestValuesTableFactory.registerData(
                        Arrays.asList(
                                Row.of(1, new byte[][] {new byte[] {78, 69, 87}, null}),
                                Row.of(3, new byte[0][])));
        sEnv.executeSql(
                        String.format(
                                "CREATE TEMPORARY TABLE RAW_ARRAY_BLOB_UPDATE_SOURCE "
                                        + "(id INT, pictures ARRAY<BYTES>) "
                                        + "WITH ('connector'='values', 'bounded'='true', 'data-id'='%s')",
                                sourceDataId))
                .await();
        sEnv.executeSql(
                        "INSERT INTO RAW_ARRAY_BLOB_S "
                                + "SELECT * FROM RAW_ARRAY_BLOB_UPDATE_SOURCE")
                .await();

        builder(warehouse, database, "RAW_ARRAY_BLOB_T")
                .withMergeCondition("RAW_ARRAY_BLOB_T.id=RAW_ARRAY_BLOB_S.id")
                .withMatchedUpdateSet("RAW_ARRAY_BLOB_T.pictures=RAW_ARRAY_BLOB_S.pictures")
                .withSourceTable("RAW_ARRAY_BLOB_S")
                .withSinkParallelism(1)
                .build()
                .run();

        testBatchRead(
                "SELECT id, CARDINALITY(pictures), pictures[1], pictures[2] "
                        + "FROM RAW_ARRAY_BLOB_T ORDER BY id",
                Arrays.asList(
                        changelogRow("+I", 1, 2, new byte[] {78, 69, 87}, null),
                        changelogRow("+I", 2, 1, new byte[] {65, 66, 67}, null),
                        changelogRow("+I", 3, 0, null, null)));
    }

    @Test
    public void testUpdateRawMapBlobColumn() throws Exception {
        sEnv.executeSql(
                buildDdl(
                        "RAW_MAP_BLOB_T",
                        Arrays.asList("id INT", "pictures MAP<STRING, BYTES>"),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        new HashMap<String, String>() {
                            {
                                put(ROW_TRACKING_ENABLED.key(), "true");
                                put(DATA_EVOLUTION_ENABLED.key(), "true");
                                put("blob-field", "pictures");
                            }
                        }));
        Map<String, byte[]> oldPictures = new LinkedHashMap<>();
        oldPictures.put("old", new byte[] {72, 101, 108, 108, 111});
        Map<String, byte[]> keptPictures = new LinkedHashMap<>();
        keptPictures.put("keep", new byte[] {65, 66, 67});
        String targetDataId =
                TestValuesTableFactory.registerData(
                        Arrays.asList(
                                Row.of(1, oldPictures), Row.of(2, keptPictures), Row.of(3, null)));
        sEnv.executeSql(
                        String.format(
                                "CREATE TEMPORARY TABLE RAW_MAP_BLOB_TARGET_SOURCE "
                                        + "(id INT, pictures MAP<STRING, BYTES>) "
                                        + "WITH ('connector'='values', 'bounded'='true', 'data-id'='%s')",
                                targetDataId))
                .await();
        sEnv.executeSql("INSERT INTO RAW_MAP_BLOB_T SELECT * FROM RAW_MAP_BLOB_TARGET_SOURCE")
                .await();
        sEnv.executeSql(
                buildDdl(
                        "RAW_MAP_BLOB_S",
                        Arrays.asList("id INT", "pictures MAP<STRING, BYTES>"),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        Collections.emptyMap()));
        Map<String, byte[]> newPictures = new LinkedHashMap<>();
        newPictures.put("new", new byte[] {78, 69, 87});
        String sourceDataId =
                TestValuesTableFactory.registerData(
                        Arrays.asList(Row.of(1, newPictures), Row.of(3, new LinkedHashMap<>())));
        sEnv.executeSql(
                        String.format(
                                "CREATE TEMPORARY TABLE RAW_MAP_BLOB_UPDATE_SOURCE "
                                        + "(id INT, pictures MAP<STRING, BYTES>) "
                                        + "WITH ('connector'='values', 'bounded'='true', 'data-id'='%s')",
                                sourceDataId))
                .await();
        sEnv.executeSql("INSERT INTO RAW_MAP_BLOB_S SELECT * FROM RAW_MAP_BLOB_UPDATE_SOURCE")
                .await();

        builder(warehouse, database, "RAW_MAP_BLOB_T")
                .withMergeCondition("RAW_MAP_BLOB_T.id=RAW_MAP_BLOB_S.id")
                .withMatchedUpdateSet("RAW_MAP_BLOB_T.pictures=RAW_MAP_BLOB_S.pictures")
                .withSourceTable("RAW_MAP_BLOB_S")
                .withSinkParallelism(1)
                .build()
                .run();

        testBatchRead(
                "SELECT id, CARDINALITY(pictures), pictures['old'], pictures['keep'], pictures['new'] "
                        + "FROM RAW_MAP_BLOB_T ORDER BY id",
                Arrays.asList(
                        changelogRow("+I", 1, 1, null, null, new byte[] {78, 69, 87}),
                        changelogRow("+I", 2, 1, null, new byte[] {65, 66, 67}, null),
                        changelogRow("+I", 3, 0, null, null, null)));
    }

    @Test
    public void testUpdateNonBlobColumnOnRawBlobTableWithSplitFiles() throws Exception {
        sEnv.executeSql(
                buildDdl(
                        "RAW_BLOB_SPLIT_T",
                        Arrays.asList("id INT", "name STRING", "picture BYTES"),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        new HashMap<String, String>() {
                            {
                                put(ROW_TRACKING_ENABLED.key(), "true");
                                put(DATA_EVOLUTION_ENABLED.key(), "true");
                                put("blob-field", "picture");
                                put(CoreOptions.BLOB_TARGET_FILE_SIZE.key(), "1 b");
                                put("sink.parallelism", "1");
                            }
                        }));
        insertInto(
                "RAW_BLOB_SPLIT_T",
                "(1, 'name1', X'48656C6C6F')",
                "(2, 'name2', X'5945')",
                "(3, 'name3', X'414243')");
        testBatchRead(
                "SELECT COUNT(*) > 1 FROM `RAW_BLOB_SPLIT_T$files` "
                        + "WHERE file_path LIKE '%.blob'",
                Collections.singletonList(changelogRow("+I", true)));

        sEnv.executeSql(
                buildDdl(
                        "RAW_BLOB_SPLIT_S",
                        Arrays.asList("id INT", "name STRING"),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        Collections.emptyMap()));
        insertInto("RAW_BLOB_SPLIT_S", "(1, 'updated_name1')");

        builder(warehouse, database, "RAW_BLOB_SPLIT_T")
                .withMergeCondition("RAW_BLOB_SPLIT_T.id=RAW_BLOB_SPLIT_S.id")
                .withMatchedUpdateSet("RAW_BLOB_SPLIT_T.name=RAW_BLOB_SPLIT_S.name")
                .withSourceTable("RAW_BLOB_SPLIT_S")
                .withSinkParallelism(1)
                .build()
                .run();

        List<Row> expected =
                Arrays.asList(
                        changelogRow("+I", 1, "updated_name1"),
                        changelogRow("+I", 2, "name2"),
                        changelogRow("+I", 3, "name3"));
        testBatchRead("SELECT id, name FROM RAW_BLOB_SPLIT_T ORDER BY id", expected);
    }

    @Test
    public void testUpdateNonBlobColumnOnRawArrayBlobTableWithSplitFiles() throws Exception {
        sEnv.executeSql(
                buildDdl(
                        "RAW_ARRAY_BLOB_SPLIT_T",
                        Arrays.asList("id INT", "name STRING", "pictures ARRAY<BYTES>"),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        new HashMap<String, String>() {
                            {
                                put(ROW_TRACKING_ENABLED.key(), "true");
                                put(DATA_EVOLUTION_ENABLED.key(), "true");
                                put("blob-field", "pictures");
                                put(CoreOptions.BLOB_TARGET_FILE_SIZE.key(), "1 b");
                                put("sink.parallelism", "1");
                            }
                        }));
        String dataId =
                TestValuesTableFactory.registerData(
                        Arrays.asList(
                                Row.of(
                                        1,
                                        "name1",
                                        new byte[][] {
                                            new byte[] {72, 101, 108, 108, 111},
                                            new byte[] {89, 69}
                                        }),
                                Row.of(2, "name2", new byte[][] {new byte[] {65, 66, 67}}),
                                Row.of(3, "name3", null)));
        sEnv.executeSql(
                        String.format(
                                "CREATE TEMPORARY TABLE RAW_ARRAY_BLOB_SPLIT_SOURCE "
                                        + "(id INT, name STRING, pictures ARRAY<BYTES>) "
                                        + "WITH ('connector'='values', 'bounded'='true', 'data-id'='%s')",
                                dataId))
                .await();
        sEnv.executeSql(
                        "INSERT INTO RAW_ARRAY_BLOB_SPLIT_T "
                                + "SELECT * FROM RAW_ARRAY_BLOB_SPLIT_SOURCE")
                .await();
        testBatchRead(
                "SELECT COUNT(*) > 1 FROM `RAW_ARRAY_BLOB_SPLIT_T$files` "
                        + "WHERE file_path LIKE '%.blob'",
                Collections.singletonList(changelogRow("+I", true)));

        sEnv.executeSql(
                buildDdl(
                        "RAW_ARRAY_BLOB_SPLIT_S",
                        Arrays.asList("id INT", "name STRING"),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        Collections.emptyMap()));
        insertInto("RAW_ARRAY_BLOB_SPLIT_S", "(1, 'updated_name1')");

        builder(warehouse, database, "RAW_ARRAY_BLOB_SPLIT_T")
                .withMergeCondition("RAW_ARRAY_BLOB_SPLIT_T.id=RAW_ARRAY_BLOB_SPLIT_S.id")
                .withMatchedUpdateSet("RAW_ARRAY_BLOB_SPLIT_T.name=RAW_ARRAY_BLOB_SPLIT_S.name")
                .withSourceTable("RAW_ARRAY_BLOB_SPLIT_S")
                .withSinkParallelism(1)
                .build()
                .run();

        List<Row> expected =
                Arrays.asList(
                        changelogRow(
                                "+I",
                                1,
                                "updated_name1",
                                new byte[] {72, 101, 108, 108, 111},
                                new byte[] {89, 69}),
                        changelogRow("+I", 2, "name2", new byte[] {65, 66, 67}, null),
                        changelogRow("+I", 3, "name3", null, null));
        testBatchRead(
                "SELECT id, name, pictures[1], pictures[2] "
                        + "FROM RAW_ARRAY_BLOB_SPLIT_T ORDER BY id",
                expected);
    }

    @Test
    public void testUpdateNonBlobColumnOnRawMapBlobTableWithSplitFiles() throws Exception {
        sEnv.executeSql(
                buildDdl(
                        "RAW_MAP_BLOB_SPLIT_T",
                        Arrays.asList("id INT", "name STRING", "pictures MAP<STRING, BYTES>"),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        new HashMap<String, String>() {
                            {
                                put(ROW_TRACKING_ENABLED.key(), "true");
                                put(DATA_EVOLUTION_ENABLED.key(), "true");
                                put("blob-field", "pictures");
                                put(CoreOptions.BLOB_TARGET_FILE_SIZE.key(), "1 b");
                                put("sink.parallelism", "1");
                            }
                        }));
        Map<String, byte[]> firstPictures = new LinkedHashMap<>();
        firstPictures.put("first", new byte[] {72, 101, 108, 108, 111});
        firstPictures.put("second", new byte[] {89, 69});
        Map<String, byte[]> secondPictures = new LinkedHashMap<>();
        secondPictures.put("first", new byte[] {65, 66, 67});
        String dataId =
                TestValuesTableFactory.registerData(
                        Arrays.asList(
                                Row.of(1, "name1", firstPictures),
                                Row.of(2, "name2", secondPictures),
                                Row.of(3, "name3", null)));
        sEnv.executeSql(
                        String.format(
                                "CREATE TEMPORARY TABLE RAW_MAP_BLOB_SPLIT_SOURCE "
                                        + "(id INT, name STRING, pictures MAP<STRING, BYTES>) "
                                        + "WITH ('connector'='values', 'bounded'='true', 'data-id'='%s')",
                                dataId))
                .await();
        sEnv.executeSql(
                        "INSERT INTO RAW_MAP_BLOB_SPLIT_T "
                                + "SELECT * FROM RAW_MAP_BLOB_SPLIT_SOURCE")
                .await();
        testBatchRead(
                "SELECT COUNT(*) > 1 FROM `RAW_MAP_BLOB_SPLIT_T$files` "
                        + "WHERE file_path LIKE '%.blob'",
                Collections.singletonList(changelogRow("+I", true)));

        sEnv.executeSql(
                buildDdl(
                        "RAW_MAP_BLOB_SPLIT_S",
                        Arrays.asList("id INT", "name STRING"),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        Collections.emptyMap()));
        insertInto("RAW_MAP_BLOB_SPLIT_S", "(1, 'updated_name1')");

        builder(warehouse, database, "RAW_MAP_BLOB_SPLIT_T")
                .withMergeCondition("RAW_MAP_BLOB_SPLIT_T.id=RAW_MAP_BLOB_SPLIT_S.id")
                .withMatchedUpdateSet("RAW_MAP_BLOB_SPLIT_T.name=RAW_MAP_BLOB_SPLIT_S.name")
                .withSourceTable("RAW_MAP_BLOB_SPLIT_S")
                .withSinkParallelism(1)
                .build()
                .run();

        List<Row> expected =
                Arrays.asList(
                        changelogRow(
                                "+I",
                                1,
                                "updated_name1",
                                new byte[] {72, 101, 108, 108, 111},
                                new byte[] {89, 69}),
                        changelogRow("+I", 2, "name2", new byte[] {65, 66, 67}, null),
                        changelogRow("+I", 3, "name3", null, null));
        testBatchRead(
                "SELECT id, name, pictures['first'], pictures['second'] "
                        + "FROM RAW_MAP_BLOB_SPLIT_T ORDER BY id",
                expected);
    }

    @Test
    public void testUpdateNonBlobColumnOnDescriptorBlobTableSucceeds() throws Exception {
        // Create a table with descriptor BLOB column.
        // Previously, MERGE INTO would reject ANY table with BLOB columns.
        // With our change, tables with descriptor-based BLOB columns are accepted
        // as long as the BLOB column itself is descriptor-based.
        sEnv.executeSql(
                buildDdl(
                        "DESC_BLOB_T",
                        Arrays.asList("id INT", "name STRING", "picture BYTES"),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        new HashMap<String, String>() {
                            {
                                put(ROW_TRACKING_ENABLED.key(), "true");
                                put(DATA_EVOLUTION_ENABLED.key(), "true");
                                put("blob-field", "picture");
                                put("blob-descriptor-field", "picture");
                            }
                        }));

        // Insert data with descriptor-based BLOB
        BlobDescriptor desc1 = new BlobDescriptor("file:///dummy/blob1", 0, 2);
        BlobDescriptor desc2 = new BlobDescriptor("file:///dummy/blob2", 0, 2);
        insertInto(
                "DESC_BLOB_T", String.format("(1, 'name1', X'%s')", bytesToHex(desc1.serialize())));
        insertInto(
                "DESC_BLOB_T", String.format("(2, 'name2', X'%s')", bytesToHex(desc2.serialize())));

        // Create source table for the update (only non-BLOB columns)
        sEnv.executeSql(
                buildDdl(
                        "DESC_BLOB_S",
                        Arrays.asList("id INT", "name STRING"),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        new HashMap<String, String>() {
                            {
                                put(ROW_TRACKING_ENABLED.key(), "true");
                                put(DATA_EVOLUTION_ENABLED.key(), "true");
                            }
                        }));
        insertInto("DESC_BLOB_S", "(1, 'updated_name1')");

        // Update only the 'name' column via MERGE INTO.
        // This should succeed — the table has BLOB columns but they are descriptor-based.
        builder(warehouse, database, "DESC_BLOB_T")
                .withMergeCondition("DESC_BLOB_T.id=DESC_BLOB_S.id")
                .withMatchedUpdateSet("DESC_BLOB_T.name=DESC_BLOB_S.name")
                .withSourceTable("DESC_BLOB_S")
                .withSinkParallelism(1)
                .build()
                .run();

        // Verify: id=1 name updated, id=2 unchanged
        List<Row> expected =
                Arrays.asList(
                        changelogRow("+I", 1, "updated_name1"), changelogRow("+I", 2, "name2"));
        testBatchRead("SELECT id, name FROM DESC_BLOB_T ORDER BY id", expected);
    }

    @Test
    public void testUpdateRawBlobColumnSplitsFilesAndKeepsUnchangedPayload() throws Exception {
        byte[] large = new byte[64 * 1024];
        Arrays.fill(large, (byte) 7);
        sEnv.executeSql(
                buildDdl(
                        "BLOB_SPLIT_UPDATE_T",
                        Arrays.asList("id INT", "picture BYTES"),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        new HashMap<String, String>() {
                            {
                                put(ROW_TRACKING_ENABLED.key(), "true");
                                put(DATA_EVOLUTION_ENABLED.key(), "true");
                                put("blob-field", "picture");
                                put(CoreOptions.BLOB_TARGET_FILE_SIZE.key(), "1 b");
                                put("sink.parallelism", "1");
                            }
                        }));
        String targetDataId =
                TestValuesTableFactory.registerData(
                        Arrays.asList(
                                Row.of(1, new byte[] {1}),
                                Row.of(2, large),
                                Row.of(3, new byte[] {3})));
        sEnv.executeSql(
                        String.format(
                                "CREATE TEMPORARY TABLE BLOB_SPLIT_UPDATE_TARGET_SOURCE "
                                        + "(id INT, picture BYTES) "
                                        + "WITH ('connector'='values', 'bounded'='true', 'data-id'='%s')",
                                targetDataId))
                .await();
        sEnv.executeSql(
                        "INSERT INTO BLOB_SPLIT_UPDATE_T "
                                + "SELECT * FROM BLOB_SPLIT_UPDATE_TARGET_SOURCE")
                .await();
        long sequenceBeforeUpdate = maxSequence("BLOB_SPLIT_UPDATE_T");

        sEnv.executeSql(
                buildDdl(
                        "BLOB_SPLIT_UPDATE_S",
                        Arrays.asList("id INT", "picture BYTES"),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        Collections.emptyMap()));
        // Two updated payloads force rolling regardless of the initial row-ID order.
        insertInto("BLOB_SPLIT_UPDATE_S", "(1, X'02')", "(3, X'04')");

        builder(warehouse, database, "BLOB_SPLIT_UPDATE_T")
                .withMergeCondition("BLOB_SPLIT_UPDATE_T.id=BLOB_SPLIT_UPDATE_S.id")
                .withMatchedUpdateSet("BLOB_SPLIT_UPDATE_T.picture=BLOB_SPLIT_UPDATE_S.picture")
                .withSourceTable("BLOB_SPLIT_UPDATE_S")
                .withSinkParallelism(1)
                .build()
                .run();

        testBatchRead(
                "SELECT id, picture FROM BLOB_SPLIT_UPDATE_T ORDER BY id",
                Arrays.asList(
                        changelogRow("+I", 1, new byte[] {2}),
                        changelogRow("+I", 2, large),
                        changelogRow("+I", 3, new byte[] {4})));

        List<Row> newBlobFiles = new ArrayList<>();
        boolean sawOriginalLargeFile = false;
        for (Row file :
                collect(
                        "SELECT first_row_id, record_count, file_size_in_bytes, max_sequence_number "
                                + "FROM `BLOB_SPLIT_UPDATE_T$files` WHERE file_path LIKE '%.blob'")) {
            long sequence = ((Number) file.getField(3)).longValue();
            long size = ((Number) file.getField(2)).longValue();
            if (sequence <= sequenceBeforeUpdate) {
                if (size >= large.length) {
                    sawOriginalLargeFile = true;
                }
            } else {
                newBlobFiles.add(file);
            }
        }
        assertTrue(sawOriginalLargeFile);
        newBlobFiles.sort(
                (left, right) ->
                        Long.compare(
                                ((Number) left.getField(0)).longValue(),
                                ((Number) right.getField(0)).longValue()));
        assertTrue(newBlobFiles.size() > 1);
        long expectedRowId = 0;
        long totalRecords = 0;
        for (Row file : newBlobFiles) {
            long firstRowId = ((Number) file.getField(0)).longValue();
            long recordCount = ((Number) file.getField(1)).longValue();
            long size = ((Number) file.getField(2)).longValue();
            assertEquals(expectedRowId, firstRowId);
            assertTrue(size < 4096);
            expectedRowId += recordCount;
            totalRecords += recordCount;
        }
        assertEquals(3L, totalRecords);
    }

    @Test
    public void testUpdateRawBlobColumnTwice() throws Exception {
        sEnv.executeSql(
                buildDdl(
                        "BLOB_TWICE_T",
                        Arrays.asList("id INT", "picture BYTES"),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        new HashMap<String, String>() {
                            {
                                put(ROW_TRACKING_ENABLED.key(), "true");
                                put(DATA_EVOLUTION_ENABLED.key(), "true");
                                put("blob-field", "picture");
                            }
                        }));
        insertInto("BLOB_TWICE_T", "(1, X'01')", "(2, X'02')", "(3, X'03')");
        sEnv.executeSql(
                buildDdl(
                        "BLOB_TWICE_S1",
                        Arrays.asList("id INT", "picture BYTES"),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        Collections.emptyMap()));
        insertInto("BLOB_TWICE_S1", "(1, X'11')");
        builder(warehouse, database, "BLOB_TWICE_T")
                .withMergeCondition("BLOB_TWICE_T.id=BLOB_TWICE_S1.id")
                .withMatchedUpdateSet("BLOB_TWICE_T.picture=BLOB_TWICE_S1.picture")
                .withSourceTable("BLOB_TWICE_S1")
                .withSinkParallelism(1)
                .build()
                .run();

        sEnv.executeSql(
                buildDdl(
                        "BLOB_TWICE_S2",
                        Arrays.asList("id INT", "picture BYTES"),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        Collections.emptyMap()));
        insertInto("BLOB_TWICE_S2", "(1, X'21')", "(3, X'23')");
        builder(warehouse, database, "BLOB_TWICE_T")
                .withMergeCondition("BLOB_TWICE_T.id=BLOB_TWICE_S2.id")
                .withMatchedUpdateSet("BLOB_TWICE_T.picture=BLOB_TWICE_S2.picture")
                .withSourceTable("BLOB_TWICE_S2")
                .withSinkParallelism(1)
                .build()
                .run();

        testBatchRead(
                "SELECT id, picture FROM BLOB_TWICE_T ORDER BY id",
                Arrays.asList(
                        changelogRow("+I", 1, new byte[] {0x21}),
                        changelogRow("+I", 2, new byte[] {2}),
                        changelogRow("+I", 3, new byte[] {0x23})));
    }

    @Test
    public void testUpdateRawBlobColumnFromDescriptor() throws Exception {
        File external = new File(warehouse, "external-blob.bin");
        byte[] payload = "from-descriptor".getBytes(StandardCharsets.UTF_8);
        Files.write(external.toPath(), payload);
        String uri = external.toURI().toString();

        sEnv.executeSql(
                buildDdl(
                        "BLOB_DESC_MERGE_T",
                        Arrays.asList("id INT", "picture BYTES"),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        new HashMap<String, String>() {
                            {
                                put(ROW_TRACKING_ENABLED.key(), "true");
                                put(DATA_EVOLUTION_ENABLED.key(), "true");
                                put("blob-field", "picture");
                            }
                        }));
        insertInto("BLOB_DESC_MERGE_T", "(1, X'00')", "(2, X'01')");
        sEnv.executeSql(
                buildDdl(
                        "BLOB_DESC_MERGE_S",
                        Arrays.asList("id INT", "picture BYTES"),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        Collections.emptyMap()));
        sEnv.executeSql(
                        "INSERT INTO BLOB_DESC_MERGE_S "
                                + "SELECT 1, sys.path_to_descriptor('"
                                + uri
                                + "')")
                .await();

        builder(warehouse, database, "BLOB_DESC_MERGE_T")
                .withMergeCondition("BLOB_DESC_MERGE_T.id=BLOB_DESC_MERGE_S.id")
                .withMatchedUpdateSet("BLOB_DESC_MERGE_T.picture=BLOB_DESC_MERGE_S.picture")
                .withSourceTable("BLOB_DESC_MERGE_S")
                .withSinkParallelism(1)
                .build()
                .run();

        testBatchRead(
                "SELECT id, picture FROM BLOB_DESC_MERGE_T ORDER BY id",
                Arrays.asList(
                        changelogRow("+I", 1, payload), changelogRow("+I", 2, new byte[] {1})));
    }

    @Test
    public void testUpdateRawBlobColumnWithAppendWriteBuffer() throws Exception {
        sEnv.executeSql(
                buildDdl(
                        "BLOB_BUFFER_T",
                        Arrays.asList("id INT", "picture BYTES"),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        new HashMap<String, String>() {
                            {
                                put(ROW_TRACKING_ENABLED.key(), "true");
                                put(DATA_EVOLUTION_ENABLED.key(), "true");
                                put("blob-field", "picture");
                                put(CoreOptions.WRITE_BUFFER_FOR_APPEND.key(), "true");
                            }
                        }));
        insertInto("BLOB_BUFFER_T", "(1, X'01')", "(2, X'02')");
        sEnv.executeSql(
                buildDdl(
                        "BLOB_BUFFER_S",
                        Arrays.asList("id INT", "picture BYTES"),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        Collections.emptyMap()));
        insertInto("BLOB_BUFFER_S", "(1, X'11')");

        builder(warehouse, database, "BLOB_BUFFER_T")
                .withMergeCondition("BLOB_BUFFER_T.id=BLOB_BUFFER_S.id")
                .withMatchedUpdateSet("BLOB_BUFFER_T.picture=BLOB_BUFFER_S.picture")
                .withSourceTable("BLOB_BUFFER_S")
                .withSinkParallelism(1)
                .build()
                .run();

        testBatchRead(
                "SELECT id, picture FROM BLOB_BUFFER_T ORDER BY id",
                Arrays.asList(
                        changelogRow("+I", 1, new byte[] {0x11}),
                        changelogRow("+I", 2, new byte[] {2})));
    }

    @Test
    public void testUpdateRawBlobColumnNullOnInvalidDescriptorUri() throws Exception {
        sEnv.executeSql(
                buildDdl(
                        "BLOB_FETCH_FAIL_T",
                        Arrays.asList("id INT", "picture BYTES"),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        new HashMap<String, String>() {
                            {
                                put(ROW_TRACKING_ENABLED.key(), "true");
                                put(DATA_EVOLUTION_ENABLED.key(), "true");
                                put("blob-field", "picture");
                                put(CoreOptions.BLOB_WRITE_NULL_ON_FETCH_FAILURE.key(), "true");
                            }
                        }));
        insertInto("BLOB_FETCH_FAIL_T", "(1, X'01')", "(2, X'02')");
        sEnv.executeSql(
                buildDdl(
                        "BLOB_FETCH_FAIL_S",
                        Arrays.asList("id INT", "picture BYTES"),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        Collections.emptyMap()));
        sEnv.executeSql(
                        "INSERT INTO BLOB_FETCH_FAIL_S SELECT 1, sys.path_to_descriptor("
                                + "'https://img.alicdn.com/imgextra/##1304008055350781673')")
                .await();

        builder(warehouse, database, "BLOB_FETCH_FAIL_T")
                .withMergeCondition("BLOB_FETCH_FAIL_T.id=BLOB_FETCH_FAIL_S.id")
                .withMatchedUpdateSet("BLOB_FETCH_FAIL_T.picture=BLOB_FETCH_FAIL_S.picture")
                .withSourceTable("BLOB_FETCH_FAIL_S")
                .withSinkParallelism(1)
                .build()
                .run();

        testBatchRead(
                "SELECT id, picture FROM BLOB_FETCH_FAIL_T ORDER BY id",
                Arrays.asList(changelogRow("+I", 1, null), changelogRow("+I", 2, new byte[] {2})));
    }

    @ParameterizedTest
    @ValueSource(strings = {"video", "audio"})
    public void testUpdateMediaFrameFieldThrowsError(String media) throws Exception {
        sEnv.executeSql(
                buildDdl(
                        "MEDIA_FRAME_T",
                        Arrays.asList("id INT", "frame BYTES"),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        new HashMap<String, String>() {
                            {
                                put(ROW_TRACKING_ENABLED.key(), "true");
                                put(DATA_EVOLUTION_ENABLED.key(), "true");
                                put(media + "-frame-field", "frame");
                            }
                        }));
        insertInto("MEDIA_FRAME_T", "(1, CAST(NULL AS BYTES))");
        sEnv.executeSql(
                buildDdl(
                        "MEDIA_FRAME_S",
                        Arrays.asList("id INT", "frame BYTES"),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        Collections.emptyMap()));
        insertInto("MEDIA_FRAME_S", "(1, X'01')");

        IllegalStateException thrown =
                Assertions.assertThrows(
                        IllegalStateException.class,
                        () ->
                                builder(warehouse, database, "MEDIA_FRAME_T")
                                        .withMergeCondition("MEDIA_FRAME_T.id=MEDIA_FRAME_S.id")
                                        .withMatchedUpdateSet(
                                                "MEDIA_FRAME_T.frame=MEDIA_FRAME_S.frame")
                                        .withSourceTable("MEDIA_FRAME_S")
                                        .withSinkParallelism(1)
                                        .build()
                                        .run());
        assertTrue(thrown.getMessage().contains(media + "-frame field"));
        assertTrue(thrown.getMessage().contains(media + "-frame-field"));
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1})
    public void testDirectRowIdMergeAfterDroppingPartition(int droppedPartition) throws Exception {
        sEnv.executeSql(
                "CREATE TABLE gap_target (id INT, v INT, p INT) PARTITIONED BY (p) "
                        + "WITH ('bucket' = '-1', 'row-tracking.enabled' = 'true', "
                        + "'data-evolution.enabled' = 'true')");
        insertInto("gap_target", "(10, 1, 0)");
        insertInto("gap_target", "(20, 2, 1)");
        insertInto("gap_target", "(30, 3, 2)", "(31, 4, 2)");
        sEnv.executeSql("CREATE TABLE gap_source (rid BIGINT, v INT)");
        bEnv.executeSql(
                        "INSERT INTO gap_source SELECT _ROW_ID, v + 10 "
                                + "FROM `gap_target$row_tracking` WHERE id <> 31")
                .await();
        sEnv.executeSql("ALTER TABLE gap_target DROP PARTITION (p = " + droppedPartition + ")");
        long sequenceBeforeMerge = maxSequence("gap_target");

        builder(warehouse, database, "gap_target")
                .withMergeCondition("gap_target._ROW_ID = gap_source.rid")
                .withMatchedUpdateSet("gap_target.v = gap_source.v")
                .withSourceTable("gap_source")
                .withSinkParallelism(1)
                .build()
                .run();

        testBatchRead(
                "SELECT id, v, p FROM gap_target ORDER BY id",
                Arrays.asList(
                        droppedPartition == 0
                                ? changelogRow("+I", 20, 12, 1)
                                : changelogRow("+I", 10, 11, 0),
                        changelogRow("+I", 30, 13, 2),
                        changelogRow("+I", 31, 4, 2)));
        assertEquals(
                2L,
                collect(
                                "SELECT COUNT(*) FROM `gap_target$files` WHERE max_sequence_number > "
                                        + sequenceBeforeMerge)
                        .get(0)
                        .getField(0));
    }

    @Test
    public void testDirectRowIdMergeWithNullSourceRowId() throws Exception {
        sEnv.executeSql("CREATE TABLE null_source (rid BIGINT, name STRING)");
        bEnv.executeSql(
                        "INSERT INTO null_source SELECT _ROW_ID, 'updated' "
                                + "FROM `T$row_tracking` WHERE id = 2 "
                                + "UNION ALL SELECT CAST(NULL AS BIGINT), 'unmatched'")
                .await();

        builder(warehouse, database, "T")
                .withMergeCondition("T._ROW_ID = null_source.rid")
                .withMatchedUpdateSet("T.name = null_source.name")
                .withSourceTable("null_source")
                .withSinkParallelism(1)
                .build()
                .run();

        testBatchRead(
                "SELECT id, name FROM T WHERE id IN (1, 2, 3) ORDER BY id",
                Arrays.asList(
                        changelogRow("+I", 1, "name1"),
                        changelogRow("+I", 2, "updated"),
                        changelogRow("+I", 3, "name3")));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testDirectRowIdMergeSkipsDeletionVectorRows(boolean includeLiveRows)
            throws Exception {
        sEnv.executeSql(
                "CREATE TABLE dv_target (id INT, v INT) "
                        + "WITH ('bucket' = '-1', 'row-tracking.enabled' = 'true', "
                        + "'data-evolution.enabled' = 'true', 'deletion-vectors.enabled' = 'true', "
                        + "'sink.parallelism' = '1')");
        FileStoreTable target = getFileStoreTable("dv_target");
        BatchWriteBuilder writeBuilder = target.newBatchWriteBuilder();
        try (BatchTableWrite write = writeBuilder.newWrite();
                BatchTableCommit commit = writeBuilder.newCommit()) {
            for (int id = 1; id <= 4; id++) {
                write.write(GenericRow.of(id, id));
            }
            commit.commit(write.prepareCommit());
        }
        String filesQuery = "SELECT file_path, first_row_id, record_count FROM `dv_target$files`";
        List<Row> originalFiles = collect(filesQuery);
        assertEquals(1, originalFiles.size());
        assertEquals(4L, originalFiles.get(0).getField(2));

        sEnv.executeSql("CREATE TABLE dv_source (rid BIGINT, v INT)");
        bEnv.executeSql(
                        "INSERT INTO dv_source SELECT _ROW_ID, v + 10 "
                                + "FROM `dv_target$row_tracking` WHERE id IN "
                                + (includeLiveRows ? "(1, 2, 4)" : "(2)"))
                .await();
        if (includeLiveRows) {
            insertInto("dv_source", "(CAST(-1 AS BIGINT), 99)", "(CAST(4 AS BIGINT), 99)");
        }
        createAction(
                        DeleteAction.class,
                        "delete",
                        "--warehouse",
                        warehouse,
                        "--database",
                        database,
                        "--table",
                        "dv_target",
                        "--where",
                        "id = 2",
                        "--sink_parallelism",
                        "1")
                .run();

        assertEquals(originalFiles, collect(filesQuery));
        testBatchRead(
                "SELECT id, v FROM dv_target",
                Arrays.asList(
                        changelogRow("+I", 1, 1),
                        changelogRow("+I", 3, 3),
                        changelogRow("+I", 4, 4)));

        builder(warehouse, database, "dv_target")
                .withMergeCondition("dv_target._ROW_ID = dv_source.rid")
                .withMatchedUpdateSet("dv_target.v = dv_source.v")
                .withSourceTable("dv_source")
                .withSinkParallelism(1)
                .build()
                .run();

        testBatchRead(
                "SELECT id, v FROM dv_target",
                Arrays.asList(
                        changelogRow("+I", 1, includeLiveRows ? 11 : 1),
                        changelogRow("+I", 3, 3),
                        changelogRow("+I", 4, includeLiveRows ? 14 : 4)));
        List<Row> mergedFiles = collect(filesQuery);
        assertTrue(mergedFiles.containsAll(originalFiles));
        assertEquals(includeLiveRows ? 2 : 1, mergedFiles.size());
        if (includeLiveRows) {
            for (Row file : mergedFiles) {
                assertEquals(originalFiles.get(0).getField(1), file.getField(1));
                assertEquals(4L, file.getField(2));
            }
        }
    }

    @Test
    public void testDirectRowIdWriterScansDeletionVectorManifestOnce() throws Exception {
        sEnv.executeSql(
                "CREATE TABLE dv_target (id INT, v INT, p INT) PARTITIONED BY (p) "
                        + "WITH ('bucket' = '-1', 'row-tracking.enabled' = 'true', "
                        + "'data-evolution.enabled' = 'true', 'deletion-vectors.enabled' = 'true', "
                        + "'sink.parallelism' = '1')");
        FileStoreTable target = getFileStoreTable("dv_target");
        BatchWriteBuilder builder = target.newBatchWriteBuilder();
        List<Row> expected = new ArrayList<>();
        try (BatchTableWrite write = builder.newWrite();
                BatchTableCommit commit = builder.newCommit()) {
            for (int p = 0; p < 9; p++) {
                write.write(GenericRow.of(1, 1, p));
                write.write(GenericRow.of(2, 2, p));
                expected.add(changelogRow("+I", 1, p == 0 ? 11 : 1, p));
            }
            commit.commit(write.prepareCommit());
        }
        List<Row> updates =
                collect(
                        "SELECT _ROW_ID, v + 10 FROM `dv_target$row_tracking` "
                                + "WHERE (id = 2 AND p < 8) OR (id = 1 AND p = 0) ORDER BY _ROW_ID");
        assertEquals(9, updates.size());
        createAction(
                        DeleteAction.class,
                        "delete",
                        "--warehouse",
                        warehouse,
                        "--database",
                        database,
                        "--table",
                        "dv_target",
                        "--where",
                        "id = 2",
                        "--sink_parallelism",
                        "1")
                .run();

        String filesQuery =
                "SELECT file_path, first_row_id, record_count, `partition` FROM `dv_target$files`";
        List<Row> originalFiles = collect(filesQuery);
        assertEquals(9, originalFiles.size(), originalFiles::toString);
        CountingIndexManifestFileIO fileIO = new CountingIndexManifestFileIO();
        FileStoreTable table = FileStoreTableFactory.create(fileIO, target.location());
        Snapshot snapshot = table.snapshotManager().latestSnapshot();
        fileIO.manifest =
                table.store().newIndexFileHandler().indexManifestFilePath(snapshot.indexManifest());
        table.store()
                .newIndexFileHandler()
                .scan("DELETION_VECTORS")
                .forEach(entry -> fileIO.deletionVectorOpens.put(entry.indexFile().fileName(), 0));
        assertEquals(9, fileIO.deletionVectorOpens.size());
        fileIO.manifestOpens = 0;

        RowType sourceType = RowType.of(table.rowType().getFields().get(1), SpecialFields.ROW_ID);
        try (OneInputStreamOperatorTestHarness<InternalRow, Committable> idle =
                        partialWriter(table, snapshot, sourceType);
                OneInputStreamOperatorTestHarness<InternalRow, Committable> active =
                        partialWriter(table, snapshot, sourceType)) {
            idle.open();
            idle.endInput();
            assertTrue(idle.getOutput().isEmpty());
            active.open();
            assertEquals(0, fileIO.manifestOpens);
            Collections.reverse(updates);
            for (Row update : updates) {
                active.processElement(
                        new StreamRecord<>(GenericRow.of(update.getField(1), update.getField(0))));
            }
            active.endInput();
            assertEquals(1, fileIO.manifestOpens);
            assertEquals(8, fileIO.deletionVectorOpens.values().stream().mapToInt(i -> i).sum());
            assertEquals(
                    8, fileIO.deletionVectorOpens.values().stream().filter(i -> i == 1).count());

            assertEquals(1, active.getOutput().size());
            Committable committable = active.extractOutputValues().get(0);
            try (BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
                commit.commit(Collections.singletonList(committable.commitMessage()));
            }
        }

        testBatchRead("SELECT id, v, p FROM dv_target", expected);
        List<Row> mergedFiles = collect(filesQuery);
        assertTrue(mergedFiles.containsAll(originalFiles));
        assertEquals(10, mergedFiles.size());
        mergedFiles.removeAll(originalFiles);
        Row written = mergedFiles.get(0);
        assertEquals(2L, written.getField(2));
        assertTrue(
                originalFiles.stream()
                        .anyMatch(
                                file ->
                                        file.getField(1).equals(written.getField(1))
                                                && file.getField(3).equals(written.getField(3))));
    }

    private OneInputStreamOperatorTestHarness<InternalRow, Committable> partialWriter(
            FileStoreTable table, Snapshot snapshot, RowType sourceType) throws Exception {
        DataEvolutionPartialWriteOperator operator =
                new DataEvolutionPartialWriteOperator(
                        table,
                        sourceType,
                        Collections.singletonList("v"),
                        snapshot.id(),
                        BlobDescriptorReaderFactory.create(table),
                        true,
                        1);
        OneInputStreamOperatorTestHarness<InternalRow, Committable> harness =
                new OneInputStreamOperatorTestHarness<>(operator);
        harness.setup(new CommittableTypeInfo().createSerializer(new ExecutionConfig()));
        return harness;
    }

    private static class CountingIndexManifestFileIO extends LocalFileIO {
        private Path manifest;
        private int manifestOpens;
        private final Map<String, Integer> deletionVectorOpens = new HashMap<>();

        @Override
        public SeekableInputStream newInputStream(Path path) throws IOException {
            if (path.equals(manifest)) {
                manifestOpens++;
            }
            deletionVectorOpens.computeIfPresent(path.getName(), (name, count) -> count + 1);
            return super.newInputStream(path);
        }
    }

    private List<Row> collect(String query) throws Exception {
        List<Row> rows = new ArrayList<>();
        try (CloseableIterator<Row> iterator = bEnv.executeSql(query).collect()) {
            while (iterator.hasNext()) {
                rows.add(iterator.next());
            }
        }
        return rows;
    }

    private long maxSequence(String table) throws Exception {
        List<Row> rows = collect("SELECT MAX(max_sequence_number) FROM `" + table + "$files`");
        Object value = rows.get(0).getField(0);
        return value == null ? -1L : ((Number) value).longValue();
    }

    private void prepareTargetTable() throws Exception {
        sEnv.executeSql(
                buildDdl(
                        "T",
                        Arrays.asList("id INT", "name STRING", "`value` DOUBLE", "dt STRING"),
                        Collections.emptyList(),
                        Collections.singletonList("dt"),
                        new HashMap<String, String>() {
                            {
                                put(ROW_TRACKING_ENABLED.key(), "true");
                                put(DATA_EVOLUTION_ENABLED.key(), "true");
                            }
                        }));
        insertInto(
                "T",
                "(1, 'name1', 0.1, '01-22')",
                "(2, 'name2', 0.2, '01-22')",
                "(3, 'name3', 0.3, '01-22')",
                "(4, 'name4', 0.4, '01-22')",
                "(5, 'name5', 0.5, '01-22')",
                "(6, 'name6', 0.6, '01-22')",
                "(7, 'name7', 0.7, '01-22')",
                "(8, 'name8', 0.8, '01-22')",
                "(9, 'name9', 0.9, '01-22')",
                "(10, 'name10', 1.0, '01-22')");

        insertInto(
                "T",
                "(11, 'name11', 1.1, '01-22')",
                "(12, 'name12', 1.2, '01-22')",
                "(13, 'name13', 1.3, '01-22')",
                "(14, 'name14', 1.4, '01-22')",
                "(15, 'name15', 1.5, '01-22')",
                "(16, 'name16', 1.6, '01-22')",
                "(17, 'name17', 1.7, '01-22')",
                "(18, 'name18', 1.8, '01-22')",
                "(19, 'name19', 1.9, '01-22')",
                "(20, 'name20', 2.0, '01-22')");
    }

    private void prepareSourceTable() throws Exception {
        sEnv.executeSql(
                buildDdl(
                        "S",
                        Arrays.asList("id INT", "name STRING", "`value` DOUBLE"),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        new HashMap<String, String>() {
                            {
                                put(ROW_TRACKING_ENABLED.key(), "true");
                                put(DATA_EVOLUTION_ENABLED.key(), "true");
                            }
                        }));
        insertInto(
                "S",
                "(1, 'new_name1', 100.1)",
                "(7, 'new_name7', CAST(NULL AS DOUBLE))",
                "(11, 'new_name11', 101.1)",
                "(15, CAST(NULL AS STRING), 101.1)",
                "(18, 'new_name18', 101.8)",
                "(21, 'new_name21', 102.1)");
    }

    private DataEvolutionMergeIntoActionBuilder builder(
            String warehouse, String database, String table) {
        return new DataEvolutionMergeIntoActionBuilder(warehouse, database, table);
    }

    private class DataEvolutionMergeIntoActionBuilder {
        private final List<String> args;

        DataEvolutionMergeIntoActionBuilder(String warehouse, String database, String table) {
            this.args =
                    new ArrayList<>(
                            Arrays.asList(
                                    "data_evolution_merge_into",
                                    "--warehouse",
                                    warehouse,
                                    "--database",
                                    database,
                                    "--table",
                                    table));
        }

        public DataEvolutionMergeIntoActionBuilder withTargetAlias(String targetAlias) {
            if (targetAlias != null) {
                args.add("--target_as");
                args.add(targetAlias);
            }
            return this;
        }

        public DataEvolutionMergeIntoActionBuilder withSourceTable(String sourceTable) {
            args.add("--source_table");
            args.add(sourceTable);
            return this;
        }

        public DataEvolutionMergeIntoActionBuilder withSourceSqls(String... sourceSqls) {
            if (sourceSqls != null) {
                for (String sql : sourceSqls) {
                    args.add("--source_sql");
                    args.add(sql);
                }
            }
            return this;
        }

        public DataEvolutionMergeIntoActionBuilder withMergeCondition(String mergeCondition) {
            args.add("--on");
            args.add(mergeCondition);
            return this;
        }

        public DataEvolutionMergeIntoActionBuilder withMatchedUpdateSet(String matchedUpdateSet) {
            args.add("--matched_update_set");
            args.add(matchedUpdateSet);
            return this;
        }

        public DataEvolutionMergeIntoActionBuilder withSinkParallelism(int sinkParallelism) {
            args.add("--sink_parallelism");
            args.add(String.valueOf(sinkParallelism));
            return this;
        }

        public DataEvolutionMergeIntoAction build() {
            return createAction(DataEvolutionMergeIntoAction.class, args);
        }
    }

    private static final char[] HEX_ARRAY = "0123456789ABCDEF".toCharArray();

    private static String bytesToHex(byte[] bytes) {
        char[] hexChars = new char[bytes.length * 2];
        for (int j = 0; j < bytes.length; j++) {
            int v = bytes[j] & 0xFF;
            hexChars[j * 2] = HEX_ARRAY[v >>> 4];
            hexChars[j * 2 + 1] = HEX_ARRAY[v & 0x0F];
        }
        return new String(hexChars);
    }

    /** The test udf to test udf in merge into situation. */
    public static class StringConcatUdf extends ScalarFunction {

        public String eval(String input) {
            return input + "_test_udf";
        }
    }
}
