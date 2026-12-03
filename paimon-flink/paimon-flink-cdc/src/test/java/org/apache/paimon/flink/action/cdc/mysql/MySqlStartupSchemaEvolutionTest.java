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

package org.apache.paimon.flink.action.cdc.mysql;

import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.FileSystemCatalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.flink.action.cdc.mysql.MySqlStartupSchemaEvolution.IncompatibleSchemaException;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for adding missing columns before starting MySQL CDC. */
class MySqlStartupSchemaEvolutionTest {

    private static final Identifier TABLE = Identifier.create("test_db", "test_table");

    @TempDir java.nio.file.Path warehouse;

    @Test
    void testAddsNullableColumnsInOneVersion() throws Exception {
        try (Catalog catalog =
                new FileSystemCatalog(LocalFileIO.create(), new Path(warehouse.toUri()))) {
            FileStoreTable original = createTable(catalog);
            Schema source =
                    schema(DataTypes.STRING())
                            .column("added", DataTypes.INT().notNull(), null, "42")
                            .column("other", DataTypes.BIGINT())
                            .build();

            FileStoreTable updated = repair(catalog, original, source, source);

            assertThat(updated.schema().id()).isEqualTo(original.schema().id() + 1);
            assertThat(updated.schema().fieldNames())
                    .containsExactly("id", "value", "added", "other");
            assertThat(updated.schema().fields().subList(0, 2))
                    .isEqualTo(original.schema().fields());
            DataField added = updated.schema().fields().get(2);
            assertThat(added.type()).isEqualTo(DataTypes.INT());
            assertThat(added.defaultValue()).isNull();
            assertThat(updated.schema().fields().get(3).type()).isEqualTo(DataTypes.BIGINT());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testIncompatibleTypeOrMissingKeyPreventsAdd(boolean missingKey) throws Exception {
        try (Catalog catalog =
                new FileSystemCatalog(LocalFileIO.create(), new Path(warehouse.toUri()))) {
            FileStoreTable original = createTable(catalog);
            Schema.Builder source =
                    schema(missingKey ? DataTypes.STRING() : DataTypes.DATE())
                            .column("added", DataTypes.INT());
            if (missingKey) {
                source.column("new_key", DataTypes.INT()).primaryKey("id", "new_key");
            }
            Schema expected = source.build();

            assertThatThrownBy(() -> repair(catalog, original, expected, expected))
                    .isInstanceOf(IncompatibleSchemaException.class);
            assertThat(((FileStoreTable) catalog.getTable(TABLE)).schema())
                    .isEqualTo(original.schema());
        }
    }

    @Test
    void testConcurrentAddReloadsSchemaAndAddsRemainingColumn() throws Exception {
        try (Catalog catalog =
                new FileSystemCatalog(LocalFileIO.create(), new Path(warehouse.toUri())) {

                    private boolean concurrentAdd = true;

                    @Override
                    public void alterTable(
                            Identifier identifier,
                            List<SchemaChange> changes,
                            boolean ignoreIfNotExists)
                            throws TableNotExistException, ColumnAlreadyExistException,
                                    ColumnNotExistException {
                        if (concurrentAdd) {
                            concurrentAdd = false;
                            super.alterTable(
                                    identifier,
                                    SchemaChange.addColumn("added", DataTypes.INT()),
                                    false);
                        }
                        super.alterTable(identifier, changes, ignoreIfNotExists);
                    }
                }) {
            FileStoreTable original = createTable(catalog);
            Schema source =
                    schema(DataTypes.STRING())
                            .column("added", DataTypes.INT())
                            .column("other", DataTypes.BIGINT())
                            .build();

            FileStoreTable updated = repair(catalog, original, source, source);

            assertThat(updated.schema().fieldNames())
                    .containsExactly("id", "value", "added", "other");
            assertThat(updated.schema().id()).isEqualTo(original.schema().id() + 2);
        }
    }

    private static FileStoreTable createTable(Catalog catalog) throws Exception {
        catalog.createDatabase(TABLE.getDatabaseName(), false);
        catalog.createTable(TABLE, schema(DataTypes.STRING()).option("bucket", "1").build(), false);
        return (FileStoreTable) catalog.getTable(TABLE);
    }

    private static FileStoreTable repair(
            Catalog catalog, FileStoreTable table, Schema expected, Schema source)
            throws Exception {
        return MySqlStartupSchemaEvolution.addMissingColumns(
                catalog, TABLE, table, expected, source, true, Collections.emptyMap());
    }

    private static Schema.Builder schema(DataType valueType) {
        return Schema.newBuilder()
                .column("id", DataTypes.INT().notNull())
                .column("value", valueType)
                .primaryKey("id");
    }
}
