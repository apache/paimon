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
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for adding missing columns before starting MySQL CDC. */
class MySqlStartupSchemaEvolutionTest {

    private static final Identifier TABLE = Identifier.create("test_db", "test_table");

    @TempDir java.nio.file.Path warehouse;

    @Test
    void testAddsNullableColumnsInOneVersion() throws Exception {
        try (Catalog catalog = catalog()) {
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
            assertThat(updated.schema().fields().get(2).type()).isEqualTo(DataTypes.INT());
            assertThat(updated.schema().fields().get(2).defaultValue()).isNull();
            assertThat(updated.schema().fields().get(3).type()).isEqualTo(DataTypes.BIGINT());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testIncompatibleTypeOrMissingKeyPreventsAdd(boolean missingKey) throws Exception {
        try (Catalog catalog = catalog()) {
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
        try (Catalog catalog = racingCatalog(SchemaChange.addColumn("added", DataTypes.INT()))) {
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

    @Test
    void testConcurrentDropPreventsAdd() throws Exception {
        try (Catalog catalog = racingCatalog(SchemaChange.dropColumn("value"))) {
            FileStoreTable original = createTable(catalog);
            Schema source = schema(DataTypes.STRING()).column("added", DataTypes.INT()).build();

            assertThatThrownBy(() -> repair(catalog, original, source, source))
                    .isInstanceOf(IncompatibleSchemaException.class);

            FileStoreTable after = (FileStoreTable) catalog.getTable(TABLE);
            assertThat(after.schema().id()).isEqualTo(original.schema().id() + 1);
            assertThat(after.schema().fieldNames()).containsExactly("id");
        }
    }

    @Test
    void testConcurrentRenamePreventsAdd() throws Exception {
        try (Catalog catalog = racingCatalog(SchemaChange.renameColumn("value", "value2"))) {
            FileStoreTable original = createTable(catalog);
            Schema source = schema(DataTypes.STRING()).column("added", DataTypes.INT()).build();

            assertThatThrownBy(() -> repair(catalog, original, source, source))
                    .isInstanceOf(IncompatibleSchemaException.class);

            FileStoreTable after = (FileStoreTable) catalog.getTable(TABLE);
            assertThat(after.schema().id()).isEqualTo(original.schema().id() + 1);
            assertThat(after.schema().fieldNames()).containsExactly("id", "value2");
        }
    }

    @Test
    void testConcurrentIncompatibleAddWritesNothingMore() throws Exception {
        try (Catalog catalog = racingCatalog(SchemaChange.addColumn("added", DataTypes.STRING()))) {
            FileStoreTable original = createTable(catalog);
            Schema source =
                    schema(DataTypes.STRING())
                            .column("added", DataTypes.DATE())
                            .column("other", DataTypes.BIGINT())
                            .build();

            assertThatThrownBy(() -> repair(catalog, original, source, source))
                    .isInstanceOf(IncompatibleSchemaException.class);

            FileStoreTable after = (FileStoreTable) catalog.getTable(TABLE);
            assertThat(after.schema().id()).isEqualTo(original.schema().id() + 1);
            assertThat(after.schema().fieldNames()).containsExactly("id", "value", "added");
        }
    }

    @Test
    void testUnrelatedConcurrentAddStillCommitsRemainingColumns() throws Exception {
        try (Catalog catalog =
                racingCatalog(SchemaChange.addColumn("unrelated", DataTypes.INT()))) {
            FileStoreTable original = createTable(catalog);
            Schema source =
                    schema(DataTypes.STRING())
                            .column("added", DataTypes.INT())
                            .column("other", DataTypes.BIGINT())
                            .build();

            FileStoreTable updated = repair(catalog, original, source, source);

            assertThat(updated.schema().id()).isEqualTo(original.schema().id() + 2);
            assertThat(updated.schema().fieldNames())
                    .containsExactly("id", "value", "unrelated", "added", "other");
        }
    }

    @Test
    void testColumnAddedAndDroppedByConcurrentWritersIsNotResurrected() throws Exception {
        try (Catalog catalog = addThenDropCatalog()) {
            FileStoreTable original = createTable(catalog);
            Schema source =
                    schema(DataTypes.STRING())
                            .column("added", DataTypes.INT())
                            .column("extra", DataTypes.BIGINT())
                            .build();

            assertThatThrownBy(() -> repair(catalog, original, source, source))
                    .isInstanceOf(IncompatibleSchemaException.class);

            FileStoreTable after = (FileStoreTable) catalog.getTable(TABLE);
            assertThat(after.schema().id()).isEqualTo(original.schema().id() + 2);
            assertThat(after.schema().fieldNames()).containsExactly("id", "value");
        }
    }

    @Test
    void testExhaustedConflictsFailWithoutBeingReportedAsIncompatible() throws Exception {
        try (Catalog catalog = alwaysRacingCatalog()) {
            FileStoreTable original = createTable(catalog);
            Schema source = schema(DataTypes.STRING()).column("added", DataTypes.INT()).build();

            assertThatThrownBy(() -> repair(catalog, original, source, source))
                    .isNotInstanceOf(IncompatibleSchemaException.class)
                    .hasMessageContaining("concurrent");
        }
    }

    @Test
    void testInvalidTableOptionIsNotReportedAsIncompatible() throws Exception {
        try (Catalog catalog = catalog()) {
            FileStoreTable original = createTable(catalog);
            Schema source = schema(DataTypes.STRING()).column("added", DataTypes.INT()).build();

            assertThatThrownBy(
                            () ->
                                    repairWithConfig(
                                            catalog,
                                            original,
                                            source,
                                            source,
                                            Collections.singletonMap(
                                                    "snapshot.num-retained.min", "0")))
                    .isNotInstanceOf(IncompatibleSchemaException.class)
                    .hasMessageContaining("snapshot.num-retained.min");

            // A configuration error must fail the job, not skip a table which was never changed.
            assertThat(((FileStoreTable) catalog.getTable(TABLE)).schema())
                    .isEqualTo(original.schema());
        }
    }

    @Test
    void testChangedPrimaryKeyPreventsAdd() throws Exception {
        try (Catalog catalog = catalog()) {
            FileStoreTable original = createTable(catalog);
            // The source now identifies a row by (id, value), the Paimon table still by (id).
            Schema source =
                    Schema.newBuilder()
                            .column("id", DataTypes.INT().notNull())
                            .column("value", DataTypes.STRING())
                            .column("score", DataTypes.INT())
                            .primaryKey("id", "value")
                            .build();

            assertThatThrownBy(() -> repair(catalog, original, source, source))
                    .isInstanceOf(IncompatibleSchemaException.class);
            assertThat(((FileStoreTable) catalog.getTable(TABLE)).schema())
                    .isEqualTo(original.schema());
        }
    }

    @Test
    void testChangedPartitionKeyPreventsAdd() throws Exception {
        try (Catalog catalog = catalog()) {
            FileStoreTable original = createTable(catalog);
            Schema source =
                    Schema.newBuilder()
                            .column("id", DataTypes.INT().notNull())
                            .column("value", DataTypes.STRING())
                            .column("score", DataTypes.INT())
                            .primaryKey("id")
                            .partitionKeys("value")
                            .build();

            assertThatThrownBy(() -> repair(catalog, original, source, source))
                    .isInstanceOf(IncompatibleSchemaException.class);
            assertThat(((FileStoreTable) catalog.getTable(TABLE)).schema())
                    .isEqualTo(original.schema());
        }
    }

    @Test
    void testChangedBucketKeyPreventsAdd() throws Exception {
        try (Catalog catalog = catalog()) {
            FileStoreTable original = createTable(catalog);
            Schema source = schema(DataTypes.STRING()).column("added", DataTypes.INT()).build();

            assertThatThrownBy(
                            () ->
                                    repairWithConfig(
                                            catalog,
                                            original,
                                            source,
                                            source,
                                            Collections.singletonMap("bucket-key", "value")))
                    .isInstanceOf(IncompatibleSchemaException.class);
            assertThat(((FileStoreTable) catalog.getTable(TABLE)).schema())
                    .isEqualTo(original.schema());
        }
    }

    @Test
    void testMatchingKeysAllowAdd() throws Exception {
        try (Catalog catalog = catalog()) {
            FileStoreTable original = createTable(catalog);
            Schema source = schema(DataTypes.STRING()).column("added", DataTypes.INT()).build();

            FileStoreTable updated =
                    repairWithConfig(
                            catalog,
                            original,
                            source,
                            source,
                            Collections.singletonMap("bucket-key", "id"));

            assertThat(updated.schema().fieldNames()).containsExactly("id", "value", "added");
        }
    }

    @Test
    void testDynamicOptionsJoinTheSameAlter() throws Exception {
        try (Catalog catalog = catalog()) {
            FileStoreTable original = createTable(catalog);
            Schema source = schema(DataTypes.STRING()).column("added", DataTypes.INT()).build();

            FileStoreTable updated =
                    repairWithConfig(
                            catalog,
                            original,
                            source,
                            source,
                            Collections.singletonMap("custom.option", "v"));

            assertThat(updated.schema().id()).isEqualTo(original.schema().id() + 1);
            assertThat(updated.schema().fieldNames()).containsExactly("id", "value", "added");
            assertThat(updated.options()).containsEntry("custom.option", "v");
        }
    }

    @Test
    void testMergedShardsMustNotAddSourcePrimaryKey() throws Exception {
        try (Catalog catalog = catalog()) {
            FileStoreTable original = createTable(catalog);
            // db1.orders is keyed by (id) and db2.orders by (id, tenant), so merging the shards
            // drops the primary keys. The user pins the target key to (id).
            Schema merged =
                    Schema.newBuilder()
                            .column("id", DataTypes.INT().notNull())
                            .column("value", DataTypes.STRING())
                            .column("tenant", DataTypes.INT())
                            .build();
            Schema expected =
                    Schema.newBuilder()
                            .column("id", DataTypes.INT().notNull())
                            .column("value", DataTypes.STRING())
                            .column("tenant", DataTypes.INT())
                            .primaryKey("id")
                            .build();

            assertThatThrownBy(
                            () ->
                                    repair(
                                            catalog,
                                            original,
                                            expected,
                                            merged,
                                            Arrays.asList(shardWithIdKey(), shardWithTenantKey())))
                    .isInstanceOf(IncompatibleSchemaException.class);
            assertThat(((FileStoreTable) catalog.getTable(TABLE)).schema())
                    .isEqualTo(original.schema());
        }
    }

    @Test
    void testMergedShardsAllowOrdinaryColumn() throws Exception {
        try (Catalog catalog = catalog()) {
            catalog.createDatabase(TABLE.getDatabaseName(), false);
            catalog.createTable(
                    TABLE,
                    Schema.newBuilder()
                            .column("id", DataTypes.INT().notNull())
                            .column("value", DataTypes.STRING())
                            .column("tenant", DataTypes.INT())
                            .primaryKey("id")
                            .option("bucket", "1")
                            .build(),
                    false);
            FileStoreTable original = (FileStoreTable) catalog.getTable(TABLE);
            Schema merged =
                    Schema.newBuilder()
                            .column("id", DataTypes.INT().notNull())
                            .column("value", DataTypes.STRING())
                            .column("tenant", DataTypes.INT())
                            .column("score", DataTypes.INT())
                            .build();
            Schema expected =
                    Schema.newBuilder()
                            .column("id", DataTypes.INT().notNull())
                            .column("value", DataTypes.STRING())
                            .column("tenant", DataTypes.INT())
                            .column("score", DataTypes.INT())
                            .primaryKey("id")
                            .build();

            FileStoreTable updated =
                    repair(
                            catalog,
                            original,
                            expected,
                            merged,
                            Arrays.asList(shardWithIdKey(), shardWithTenantKey()));

            assertThat(updated.schema().fieldNames())
                    .containsExactly("id", "value", "tenant", "score");
        }
    }

    @Test
    void testMergedShardDecimalWithFewerIntegerDigitsIsRejected() throws Exception {
        try (Catalog catalog = catalog()) {
            FileStoreTable original = createTable(catalog);
            // Merging keeps DECIMAL(11, 4), which holds 7 integer digits only, so
            // 99999999.99 from the first shard cannot be represented.
            Schema shard1 =
                    Schema.newBuilder()
                            .column("id", DataTypes.INT().notNull())
                            .column("amount", DataTypes.DECIMAL(10, 2))
                            .primaryKey("id")
                            .build();
            Schema shard2 =
                    Schema.newBuilder()
                            .column("id", DataTypes.INT().notNull())
                            .column("amount", DataTypes.DECIMAL(11, 4))
                            .primaryKey("id")
                            .build();
            Schema merged =
                    Schema.newBuilder()
                            .column("id", DataTypes.INT().notNull())
                            .column("amount", DataTypes.DECIMAL(11, 4))
                            .primaryKey("id")
                            .build();

            assertThatThrownBy(
                            () ->
                                    repair(
                                            catalog,
                                            original,
                                            merged,
                                            merged,
                                            Arrays.asList(shard1, shard2)))
                    .isInstanceOf(IncompatibleSchemaException.class);
            assertThat(((FileStoreTable) catalog.getTable(TABLE)).schema())
                    .isEqualTo(original.schema());
        }
    }

    @Test
    void testMergedShardDecimalThatHoldsEveryShardIsAdded() throws Exception {
        try (Catalog catalog = catalog()) {
            FileStoreTable original = createTable(catalog);
            Schema shard1 =
                    Schema.newBuilder()
                            .column("id", DataTypes.INT().notNull())
                            .column("amount", DataTypes.DECIMAL(10, 2))
                            .primaryKey("id")
                            .build();
            Schema shard2 =
                    Schema.newBuilder()
                            .column("id", DataTypes.INT().notNull())
                            .column("amount", DataTypes.DECIMAL(12, 4))
                            .primaryKey("id")
                            .build();
            Schema merged =
                    Schema.newBuilder()
                            .column("id", DataTypes.INT().notNull())
                            .column("amount", DataTypes.DECIMAL(12, 4))
                            .primaryKey("id")
                            .build();

            FileStoreTable updated =
                    repair(catalog, original, merged, merged, Arrays.asList(shard1, shard2));

            assertThat(updated.schema().fieldNames()).containsExactly("id", "value", "amount");
            assertThat(updated.schema().fields().get(2).type()).isEqualTo(DataTypes.DECIMAL(12, 4));
        }
    }

    @Test
    void testMergedShardTypeTheOtherShardCannotWriteIsRejected() throws Exception {
        try (Catalog catalog = catalog()) {
            FileStoreTable original = createTable(catalog);
            Schema shard1 =
                    Schema.newBuilder()
                            .column("id", DataTypes.INT().notNull())
                            .column("amount", DataTypes.BIGINT())
                            .primaryKey("id")
                            .build();
            Schema shard2 =
                    Schema.newBuilder()
                            .column("id", DataTypes.INT().notNull())
                            .column("amount", DataTypes.INT())
                            .primaryKey("id")
                            .build();
            Schema merged =
                    Schema.newBuilder()
                            .column("id", DataTypes.INT().notNull())
                            .column("amount", DataTypes.INT())
                            .primaryKey("id")
                            .build();

            assertThatThrownBy(
                            () ->
                                    repair(
                                            catalog,
                                            original,
                                            merged,
                                            merged,
                                            Arrays.asList(shard1, shard2)))
                    .isInstanceOf(IncompatibleSchemaException.class);
            assertThat(((FileStoreTable) catalog.getTable(TABLE)).schema())
                    .isEqualTo(original.schema());
        }
    }

    @Test
    void testConcurrentlyAddedNarrowerColumnPreventsRemainingColumns() throws Exception {
        try (Catalog catalog = racingCatalog(SchemaChange.addColumn("v", DataTypes.INT()))) {
            FileStoreTable original = createTableWithIdOnly(catalog);
            Schema source =
                    Schema.newBuilder()
                            .column("id", DataTypes.INT().notNull())
                            .column("v", DataTypes.BIGINT())
                            .column("extra", DataTypes.INT())
                            .primaryKey("id")
                            .build();

            assertThatThrownBy(() -> repair(catalog, original, source, source))
                    .isInstanceOf(IncompatibleSchemaException.class);

            // The concurrently added column stays, but nothing else may be committed on top of it.
            FileStoreTable after = (FileStoreTable) catalog.getTable(TABLE);
            assertThat(after.schema().id()).isEqualTo(original.schema().id() + 1);
            assertThat(after.schema().fieldNames()).containsExactly("id", "v");
        }
    }

    @Test
    void testConcurrentlyAddedWiderColumnAllowsRemainingColumns() throws Exception {
        try (Catalog catalog = racingCatalog(SchemaChange.addColumn("v", DataTypes.BIGINT()))) {
            FileStoreTable original = createTableWithIdOnly(catalog);
            Schema source =
                    Schema.newBuilder()
                            .column("id", DataTypes.INT().notNull())
                            .column("v", DataTypes.INT())
                            .column("extra", DataTypes.INT())
                            .primaryKey("id")
                            .build();

            FileStoreTable updated = repair(catalog, original, source, source);

            assertThat(updated.schema().id()).isEqualTo(original.schema().id() + 2);
            assertThat(updated.schema().fieldNames()).containsExactly("id", "v", "extra");
        }
    }

    @Test
    void testConcurrentlyAddedShorterStringColumnPreventsRemainingColumns() throws Exception {
        try (Catalog catalog = racingCatalog(SchemaChange.addColumn("v", DataTypes.VARCHAR(32)))) {
            FileStoreTable original = createTableWithIdOnly(catalog);
            Schema source =
                    Schema.newBuilder()
                            .column("id", DataTypes.INT().notNull())
                            .column("v", DataTypes.VARCHAR(128))
                            .column("extra", DataTypes.INT())
                            .primaryKey("id")
                            .build();

            assertThatThrownBy(() -> repair(catalog, original, source, source))
                    .isInstanceOf(IncompatibleSchemaException.class);
            assertThat(((FileStoreTable) catalog.getTable(TABLE)).schema().fieldNames())
                    .containsExactly("id", "v");
        }
    }

    @Test
    void testPrimaryKeyDroppedAfterCommitIsRejected() throws Exception {
        try (Catalog catalog = afterCommitCatalog(SchemaChange.dropPrimaryKey())) {
            catalog.createDatabase(TABLE.getDatabaseName(), false);
            catalog.createTable(
                    TABLE,
                    Schema.newBuilder()
                            .column("id", DataTypes.INT().notNull())
                            .column("value", DataTypes.STRING())
                            .primaryKey("id")
                            .option("bucket", "1")
                            // Dropping the primary key turns this into a bucketed append table.
                            .option("bucket-key", "id")
                            .build(),
                    false);
            FileStoreTable original = (FileStoreTable) catalog.getTable(TABLE);
            Schema source = schema(DataTypes.STRING()).column("added", DataTypes.INT()).build();

            assertThatThrownBy(() -> repair(catalog, original, source, source))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("concurrent");
        }
    }

    @Test
    void testAddedColumnNarrowedAfterCommitIsRejected() throws Exception {
        try (Catalog catalog =
                afterCommitCatalog(SchemaChange.updateColumnType("added", DataTypes.INT()))) {
            FileStoreTable original = createTable(catalog);
            Schema source = schema(DataTypes.STRING()).column("added", DataTypes.BIGINT()).build();

            assertThatThrownBy(() -> repair(catalog, original, source, source))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("concurrent");
        }
    }

    @Test
    void testConcurrentDropOfTargetOnlyColumnDoesNotPreventAdd() throws Exception {
        // The Paimon table has a column which the source does not have; another writer dropping it
        // does not affect this repair.
        try (Catalog catalog = racingCatalog(SchemaChange.dropColumn("value"))) {
            FileStoreTable original = createTable(catalog);
            Schema source =
                    Schema.newBuilder()
                            .column("id", DataTypes.INT().notNull())
                            .column("score", DataTypes.INT())
                            .primaryKey("id")
                            .build();

            FileStoreTable updated = repair(catalog, original, source, source);

            assertThat(updated.schema().id()).isEqualTo(original.schema().id() + 2);
            assertThat(updated.schema().fieldNames()).containsExactly("id", "score");
        }
    }

    @Test
    void testConcurrentlyReplacedSourceColumnIsRejected() throws Exception {
        // Dropping and adding a column of the same name gives it a new field id.
        try (Catalog catalog = replacingCatalog()) {
            FileStoreTable original = createTable(catalog);
            Schema source = schema(DataTypes.STRING()).column("added", DataTypes.INT()).build();

            assertThatThrownBy(() -> repair(catalog, original, source, source))
                    .isInstanceOf(IncompatibleSchemaException.class);

            FileStoreTable after = (FileStoreTable) catalog.getTable(TABLE);
            assertThat(after.schema().fieldNames()).containsExactly("id", "value");
        }
    }

    @Test
    void testConcurrentlyAddedNotNullColumnRejectsNullableSource() throws Exception {
        try (Catalog catalog = racingCatalog(SchemaChange.renameColumn("legacy", "score"))) {
            FileStoreTable original = createTableWithNotNullLegacy(catalog);
            Schema source =
                    Schema.newBuilder()
                            .column("id", DataTypes.INT().notNull())
                            .column("score", DataTypes.INT())
                            .column("more", DataTypes.INT())
                            .primaryKey("id")
                            .build();

            assertThatThrownBy(() -> repair(catalog, original, source, source))
                    .isInstanceOf(IncompatibleSchemaException.class);
            assertThat(((FileStoreTable) catalog.getTable(TABLE)).schema().fieldNames())
                    .containsExactly("id", "score");
        }
    }

    @Test
    void testConcurrentlyAddedNotNullColumnAcceptsNotNullSource() throws Exception {
        try (Catalog catalog = racingCatalog(SchemaChange.renameColumn("legacy", "score"))) {
            FileStoreTable original = createTableWithNotNullLegacy(catalog);
            Schema source =
                    Schema.newBuilder()
                            .column("id", DataTypes.INT().notNull())
                            .column("score", DataTypes.INT().notNull())
                            .column("more", DataTypes.INT())
                            .primaryKey("id")
                            .build();

            FileStoreTable updated = repair(catalog, original, source, source);

            assertThat(updated.schema().fieldNames()).containsExactly("id", "score", "more");
        }
    }

    @Test
    void testConcurrentlyAddedNotNullColumnRejectsNullableShard() throws Exception {
        // Merging keeps shard 2's NOT NULL type, but shard 1 still allows NULL.
        try (Catalog catalog = racingCatalog(SchemaChange.renameColumn("legacy", "score"))) {
            FileStoreTable original = createTableWithNotNullLegacy(catalog);
            Schema shard1 =
                    Schema.newBuilder()
                            .column("id", DataTypes.INT().notNull())
                            .column("score", DataTypes.INT())
                            .column("more", DataTypes.INT())
                            .primaryKey("id")
                            .build();
            Schema shard2 =
                    Schema.newBuilder()
                            .column("id", DataTypes.INT().notNull())
                            .column("score", DataTypes.BIGINT().notNull())
                            .column("more", DataTypes.INT())
                            .primaryKey("id")
                            .build();
            Schema merged =
                    Schema.newBuilder()
                            .column("id", DataTypes.INT().notNull())
                            .column("score", DataTypes.BIGINT().notNull())
                            .column("more", DataTypes.INT())
                            .primaryKey("id")
                            .build();

            assertThatThrownBy(
                            () ->
                                    repair(
                                            catalog,
                                            original,
                                            merged,
                                            merged,
                                            Arrays.asList(shard1, shard2)))
                    .isInstanceOf(IncompatibleSchemaException.class);
            assertThat(((FileStoreTable) catalog.getTable(TABLE)).schema().fieldNames())
                    .containsExactly("id", "score");
        }
    }

    @Test
    void testConcurrentlyAddedNotNullColumnRejectsShardWithoutTheColumn() throws Exception {
        // A shard which does not have the column at all writes NULL for it.
        try (Catalog catalog = racingCatalog(SchemaChange.renameColumn("legacy", "score"))) {
            FileStoreTable original = createTableWithNotNullLegacy(catalog);
            Schema shard1 =
                    Schema.newBuilder()
                            .column("id", DataTypes.INT().notNull())
                            .column("more", DataTypes.INT())
                            .primaryKey("id")
                            .build();
            Schema shard2 =
                    Schema.newBuilder()
                            .column("id", DataTypes.INT().notNull())
                            .column("score", DataTypes.BIGINT().notNull())
                            .column("more", DataTypes.INT())
                            .primaryKey("id")
                            .build();
            Schema merged =
                    Schema.newBuilder()
                            .column("id", DataTypes.INT().notNull())
                            .column("score", DataTypes.BIGINT().notNull())
                            .column("more", DataTypes.INT())
                            .primaryKey("id")
                            .build();

            assertThatThrownBy(
                            () ->
                                    repair(
                                            catalog,
                                            original,
                                            merged,
                                            merged,
                                            Arrays.asList(shard1, shard2)))
                    .isInstanceOf(IncompatibleSchemaException.class);
            assertThat(((FileStoreTable) catalog.getTable(TABLE)).schema().fieldNames())
                    .containsExactly("id", "score");
        }
    }

    @Test
    void testMultipleSourceGroupsMappingToOneTargetAreRejected() {
        Set<Identifier> targets = new HashSet<>();
        MySqlStartupSchemaEvolution.checkUniqueTarget(
                targets, Identifier.create("test_db", "orders"));

        assertThatThrownBy(
                        () ->
                                MySqlStartupSchemaEvolution.checkUniqueTarget(
                                        targets, Identifier.create("test_db", "orders")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("orders");

        // Another target table is unaffected.
        MySqlStartupSchemaEvolution.checkUniqueTarget(
                targets, Identifier.create("test_db", "other"));
    }

    @Test
    void testSourcePrimaryKeysAreScopedToTheGivenSchemas() {
        Schema unrelated =
                Schema.newBuilder()
                        .column("Other_Id", DataTypes.INT().notNull())
                        .primaryKey("Other_Id")
                        .build();

        assertThat(
                        MySqlStartupSchemaEvolution.sourcePrimaryKeys(
                                Collections.singletonList(shardWithIdKey()), true))
                .containsExactly("id");
        assertThat(
                        MySqlStartupSchemaEvolution.sourcePrimaryKeys(
                                Arrays.asList(shardWithIdKey(), shardWithTenantKey(), unrelated),
                                false))
                .containsExactlyInAnyOrder("id", "tenant", "other_id");
    }

    private static Schema shardWithIdKey() {
        return Schema.newBuilder()
                .column("id", DataTypes.INT().notNull())
                .column("value", DataTypes.STRING())
                .primaryKey("id")
                .build();
    }

    private static Schema shardWithTenantKey() {
        return Schema.newBuilder()
                .column("id", DataTypes.INT().notNull())
                .column("value", DataTypes.STRING())
                .column("tenant", DataTypes.INT())
                .primaryKey("id", "tenant")
                .build();
    }

    private Catalog catalog() {
        return new FileSystemCatalog(LocalFileIO.create(), new Path(warehouse.toUri()));
    }

    /** Applies a concurrent schema change right before the startup repair commits its own. */
    private Catalog racingCatalog(SchemaChange concurrent) {
        return new FileSystemCatalog(LocalFileIO.create(), new Path(warehouse.toUri())) {

            private boolean raced;

            @Override
            public boolean alterTableIfSchemaIdMatches(
                    Identifier identifier, long expectedSchemaId, List<SchemaChange> changes)
                    throws TableNotExistException, ColumnAlreadyExistException,
                            ColumnNotExistException {
                if (!raced) {
                    raced = true;
                    super.alterTable(identifier, Collections.singletonList(concurrent), false);
                }
                return super.alterTableIfSchemaIdMatches(identifier, expectedSchemaId, changes);
            }
        };
    }

    /** Applies a new concurrent schema change before every conditional alter. */
    private Catalog alwaysRacingCatalog() {
        return new FileSystemCatalog(LocalFileIO.create(), new Path(warehouse.toUri())) {

            private int rounds;

            @Override
            public boolean alterTableIfSchemaIdMatches(
                    Identifier identifier, long expectedSchemaId, List<SchemaChange> changes)
                    throws TableNotExistException, ColumnAlreadyExistException,
                            ColumnNotExistException {
                super.alterTable(
                        identifier,
                        Collections.singletonList(
                                SchemaChange.addColumn("raced_" + rounds++, DataTypes.INT())),
                        false);
                return super.alterTableIfSchemaIdMatches(identifier, expectedSchemaId, changes);
            }
        };
    }

    /** Replaces a source column with a new one of the same name, which gives it a new field id. */
    private Catalog replacingCatalog() {
        return new FileSystemCatalog(LocalFileIO.create(), new Path(warehouse.toUri())) {

            private boolean raced;

            @Override
            public boolean alterTableIfSchemaIdMatches(
                    Identifier identifier, long expectedSchemaId, List<SchemaChange> changes)
                    throws TableNotExistException, ColumnAlreadyExistException,
                            ColumnNotExistException {
                if (!raced) {
                    raced = true;
                    super.alterTable(identifier, SchemaChange.dropColumn("value"), false);
                    super.alterTable(
                            identifier,
                            Collections.singletonList(
                                    SchemaChange.addColumn("value", DataTypes.STRING())),
                            false);
                }
                return super.alterTableIfSchemaIdMatches(identifier, expectedSchemaId, changes);
            }
        };
    }

    /** Applies a concurrent schema change right after the startup repair committed its own. */
    private Catalog afterCommitCatalog(SchemaChange afterCommit) {
        return new FileSystemCatalog(LocalFileIO.create(), new Path(warehouse.toUri())) {

            @Override
            public boolean alterTableIfSchemaIdMatches(
                    Identifier identifier, long expectedSchemaId, List<SchemaChange> changes)
                    throws TableNotExistException, ColumnAlreadyExistException,
                            ColumnNotExistException {
                boolean applied =
                        super.alterTableIfSchemaIdMatches(identifier, expectedSchemaId, changes);
                if (applied) {
                    super.alterTable(identifier, Collections.singletonList(afterCommit), false);
                }
                return applied;
            }
        };
    }

    /** Adds a column before the first conditional alter and drops it before the second one. */
    private Catalog addThenDropCatalog() {
        return new FileSystemCatalog(LocalFileIO.create(), new Path(warehouse.toUri())) {

            private int rounds;

            @Override
            public boolean alterTableIfSchemaIdMatches(
                    Identifier identifier, long expectedSchemaId, List<SchemaChange> changes)
                    throws TableNotExistException, ColumnAlreadyExistException,
                            ColumnNotExistException {
                int round = rounds++;
                if (round == 0) {
                    super.alterTable(
                            identifier,
                            Collections.singletonList(
                                    SchemaChange.addColumn("added", DataTypes.INT())),
                            false);
                } else if (round == 1) {
                    super.alterTable(
                            identifier,
                            Collections.singletonList(SchemaChange.dropColumn("added")),
                            false);
                }
                return super.alterTableIfSchemaIdMatches(identifier, expectedSchemaId, changes);
            }
        };
    }

    private static FileStoreTable createTable(Catalog catalog) throws Exception {
        catalog.createDatabase(TABLE.getDatabaseName(), false);
        catalog.createTable(TABLE, schema(DataTypes.STRING()).option("bucket", "1").build(), false);
        return (FileStoreTable) catalog.getTable(TABLE);
    }

    private static FileStoreTable createTableWithIdOnly(Catalog catalog) throws Exception {
        catalog.createDatabase(TABLE.getDatabaseName(), false);
        catalog.createTable(
                TABLE,
                Schema.newBuilder()
                        .column("id", DataTypes.INT().notNull())
                        .primaryKey("id")
                        .option("bucket", "1")
                        .build(),
                false);
        return (FileStoreTable) catalog.getTable(TABLE);
    }

    private static FileStoreTable createTableWithNotNullLegacy(Catalog catalog) throws Exception {
        catalog.createDatabase(TABLE.getDatabaseName(), false);
        catalog.createTable(
                TABLE,
                Schema.newBuilder()
                        .column("id", DataTypes.INT().notNull())
                        .column("legacy", DataTypes.BIGINT().notNull())
                        .primaryKey("id")
                        .option("bucket", "1")
                        .build(),
                false);
        return (FileStoreTable) catalog.getTable(TABLE);
    }

    private static FileStoreTable repair(
            Catalog catalog, FileStoreTable table, Schema expected, Schema source)
            throws Exception {
        return repair(catalog, table, expected, source, Collections.singletonList(source));
    }

    private static FileStoreTable repair(
            Catalog catalog,
            FileStoreTable table,
            Schema expected,
            Schema source,
            Collection<Schema> sourceSchemas)
            throws Exception {
        return repair(catalog, table, expected, source, sourceSchemas, Collections.emptyMap());
    }

    private static FileStoreTable repairWithConfig(
            Catalog catalog,
            FileStoreTable table,
            Schema expected,
            Schema source,
            Map<String, String> tableConfig)
            throws Exception {
        return repair(
                catalog, table, expected, source, Collections.singletonList(source), tableConfig);
    }

    private static FileStoreTable repair(
            Catalog catalog,
            FileStoreTable table,
            Schema expected,
            Schema source,
            Collection<Schema> sourceSchemas,
            Map<String, String> tableConfig)
            throws Exception {
        return MySqlStartupSchemaEvolution.addMissingColumns(
                catalog, TABLE, table, expected, source, sourceSchemas, true, tableConfig);
    }

    private static Schema.Builder schema(DataType valueType) {
        return Schema.newBuilder()
                .column("id", DataTypes.INT().notNull())
                .column("value", valueType)
                .primaryKey("id");
    }
}
