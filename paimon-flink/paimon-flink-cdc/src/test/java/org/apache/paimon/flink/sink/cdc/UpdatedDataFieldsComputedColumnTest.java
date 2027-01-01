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

package org.apache.paimon.flink.sink.cdc;

import org.apache.paimon.flink.action.cdc.TypeMapping;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.schema.FileSystemSchemaManager;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A computed column keeps the type of the same column in the destination table, because the
 * computed value is converted to that type when the record is written.
 */
class UpdatedDataFieldsComputedColumnTest {

    @TempDir java.nio.file.Path tempDir;

    @Test
    void testComputedColumnKeepsTypeOfExistingColumn() throws Exception {
        SchemaManager schemaManager = createSchemaManager();

        assertThat(extractSchemaChanges(schemaManager, true))
                .noneMatch(change -> change instanceof SchemaChange.UpdateColumnType);
        // Without the declaration the different type of the computed value changes the column.
        assertThat(extractSchemaChanges(schemaManager, false))
                .hasAtLeastOneElementOfType(SchemaChange.UpdateColumnType.class);
    }

    private List<SchemaChange> extractSchemaChanges(SchemaManager schemaManager, boolean computed)
            throws Exception {
        MultiTableUpdatedDataFieldsProcessFunction function =
                new MultiTableUpdatedDataFieldsProcessFunction(
                        () -> null, TypeMapping.defaultMapping());
        if (computed) {
            function.withComputedColumns(Collections.singleton("dt"));
        }
        CdcSchema updatedSchema =
                new CdcSchema(
                        Arrays.asList(
                                new DataField(0, "id", DataTypes.INT()),
                                new DataField(1, "dt", DataTypes.STRING())),
                        Collections.emptyList(),
                        null);
        return function.extractSchemaChanges(schemaManager, updatedSchema);
    }

    private SchemaManager createSchemaManager() throws Exception {
        FileSystemSchemaManager schemaManager =
                new FileSystemSchemaManager(
                        LocalFileIO.create(), new Path(tempDir.resolve("table").toUri()));
        schemaManager.createTable(
                new Schema(
                        Arrays.asList(
                                new DataField(0, "id", DataTypes.INT()),
                                new DataField(1, "dt", DataTypes.BIGINT())),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        Collections.emptyMap(),
                        ""));
        return schemaManager;
    }
}
