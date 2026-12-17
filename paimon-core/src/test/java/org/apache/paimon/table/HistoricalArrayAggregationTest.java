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
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalArray;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;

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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Time travel across different columns with the same name. */
class HistoricalArrayAggregationTest extends TableTestBase {
    @ParameterizedTest
    @CsvSource({
        "nested_update, k, nested_update, false",
        "nested_partial_update, k, nested_partial_update, false",
        "nested_update, , nested_update, false",
        "nested_update, , nested_partial_update, false",
        "collect, , nested_partial_update, false",
        "collect, , collect, true",
        "nested_update, , nested_update, true"
    })
    void testReusedArrayName(String function, String oldKey, String replacement, boolean inherited)
            throws Exception {
        RowType items =
                DataTypes.ROW(
                        DataTypes.FIELD(0, "k", DataTypes.INT()),
                        DataTypes.FIELD(1, "x", DataTypes.INT()),
                        DataTypes.FIELD(2, "v", DataTypes.INT()));
        RowType spare = DataTypes.ROW(DataTypes.FIELD(0, "x", DataTypes.INT()));
        String key = "fields.items.nested-key";
        String aggregate = "fields.items.aggregate-function";
        String strategy = "fields.items.nested-key-null-strategy";
        String defaultFunction = "fields.default-aggregate-function";
        Schema.Builder schema =
                arraySchema(items)
                        .option(inherited ? defaultFunction : aggregate, function)
                        .column("spare", DataTypes.ARRAY(spare));
        if (oldKey != null) {
            schema.option(key, oldKey);
        }
        catalog.createTable(identifier(), schema.build(), false);
        FileStoreTable table = getTable(identifier());
        for (int k = 1; k <= 2; k++) {
            write(
                    table,
                    GenericRow.of(
                            1, new GenericArray(new Object[] {GenericRow.of(k, 7, k * 10)}), null));
        }
        assertThat(values(table)).containsExactlyInAnyOrder(10, 20);
        if (inherited) {
            // The same column inherited different defaults in snapshots 2 and 3.
            catalog.alterTable(
                    identifier(), SchemaChange.setOption(defaultFunction, "first_value"), false);
            write(
                    getTable(identifier()),
                    GenericRow.of(
                            1, new GenericArray(new Object[] {GenericRow.of(3, 7, 30)}), null));
        }
        List<SchemaChange> changes = new ArrayList<>();
        changes.add(SchemaChange.dropColumn("items"));
        changes.add(SchemaChange.renameColumn("spare", "items"));
        changes.add(SchemaChange.setOption(aggregate, replacement));
        if (inherited) {
            changes.add(SchemaChange.setOption(defaultFunction, "last_value"));
        } else {
            changes.add(SchemaChange.setOption(key, "x"));
            changes.add(SchemaChange.setOption(strategy, "merge"));
        }
        catalog.alterTable(identifier(), changes, false);
        FileStoreTable current = getTable(identifier());
        Map<String, String> snapshot = Collections.singletonMap("scan.snapshot-id", "2");
        FileStoreTable historical = current.copy(snapshot);
        assertThat(values(historical)).containsExactlyInAnyOrder(10, 20);
        assertThat(historical.options().get(aggregate)).isEqualTo(function);
        assertThat(historical.options().get(key)).isEqualTo(oldKey);
        assertThat(historical.options()).doesNotContainKey(strategy);
        Map<String, String> override = Collections.singletonMap(defaultFunction, "last_value");
        FileStoreTable chained = historical.copy(override);
        if (inherited) {
            Map<String, String> together = new HashMap<>(override);
            together.putAll(snapshot);
            assertThat(values(current.copy(together))).containsExactly(20);
            assertThat(values(chained)).containsExactly(20);
            FileStoreTable clone = historical.copy(historical.schema());
            assertThat(values(clone.copy(override))).containsExactly(20);
            Map<String, String> explicit = new HashMap<>(historical.options());
            explicit.put(aggregate, "first_value");
            FileStoreTable changed = historical.copy(historical.schema().copy(explicit));
            assertThat(values(changed.copy(override))).containsExactly(10);
            assertThat(values(historical.copyWithoutTimeTravel(override))).containsExactly(20);
            FileStoreTable third = current.copy(Collections.singletonMap("scan.snapshot-id", "3"));
            assertThat(values(third)).containsExactly(10);
            assertThat(values(third.copy(snapshot))).containsExactlyInAnyOrder(10, 20);
            assertThat(values(third.copy(together))).containsExactly(20);
            assertThat(values(current.copy(override).copy(snapshot))).containsExactly(20);

            FileStoreTable runtime = current.copy(snapshot);
            runtime.coreOptions()
                    .toConfiguration()
                    .set(CoreOptions.FIELDS_DEFAULT_AGG_FUNC, "first_value");
            assertThat(values(runtime)).containsExactly(10);
            FileStoreTable explicitRuntime = current.copy(snapshot);
            explicitRuntime
                    .coreOptions()
                    .toConfiguration()
                    .set(CoreOptions.FIELDS_DEFAULT_AGG_FUNC, "first_value");
            explicitRuntime.coreOptions().toConfiguration().setString(aggregate, "last_value");
            assertThat(values(explicitRuntime)).containsExactly(20);

            FileStoreTable ordered =
                    historical.copy(Collections.singletonMap("sequence.field", "id"));
            assertThat(values(ordered.copy(Collections.singletonMap(aggregate, null))))
                    .containsExactly(20);
            ordered.coreOptions().toConfiguration().remove(aggregate);
            assertThat(values(ordered)).containsExactly(20);
        } else {
            assertThat(values(chained)).containsExactlyInAnyOrder(10, 20);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"items.dot", "a,b"})
    void testInheritedFunctionWithLiteralColumnName(String name) throws Exception {
        String defaultFunction = "fields.default-aggregate-function";
        RowType element = DataTypes.ROW(DataTypes.FIELD(0, "k", DataTypes.INT()));
        catalog.createTable(
                identifier(),
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column(name, DataTypes.ARRAY(element))
                        .column("spare", DataTypes.ARRAY(element))
                        .primaryKey("id")
                        .option("bucket", "1")
                        .option("write-only", "true")
                        .option("merge-engine", "aggregation")
                        .option(defaultFunction, "collect")
                        .build(),
                false);
        FileStoreTable original = getTable(identifier());
        for (int k = 1; k <= 2; k++) {
            write(
                    original,
                    GenericRow.of(1, new GenericArray(new Object[] {GenericRow.of(k)}), null));
        }
        catalog.alterTable(
                identifier(),
                Arrays.asList(
                        SchemaChange.dropColumn(name),
                        SchemaChange.renameColumn("spare", name),
                        SchemaChange.setOption(defaultFunction, "first_value")),
                false);
        FileStoreTable old =
                getTable(identifier()).copy(Collections.singletonMap("scan.snapshot-id", "2"));
        assertThat(read(old).get(0).getArray(1).size()).isEqualTo(2);
        String explicit = "fields." + name + ".aggregate-function";
        assertThatThrownBy(() -> read(old.copy(Collections.singletonMap(explicit, "collect"))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("can not be found in table schema");
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testReturnToReusedScalarName(boolean sequence) throws Exception {
        String function = "fields.items.aggregate-function";
        String rankFunction = "fields.rank.aggregate-function";
        catalog.createTable(
                identifier(),
                arraySchema(
                                DataTypes.ROW(
                                        DataTypes.FIELD(0, "k", DataTypes.INT()),
                                        DataTypes.FIELD(1, "v", DataTypes.INT())))
                        .option(function, "collect")
                        .column("spare", DataTypes.INT())
                        .column("rank", DataTypes.INT())
                        .option(rankFunction, "sum")
                        .build(),
                false);
        FileStoreTable table = getTable(identifier());
        write(
                table,
                GenericRow.of(1, new GenericArray(new Object[] {GenericRow.of(1, 10)}), null, 1));
        write(
                table,
                GenericRow.of(1, new GenericArray(new Object[] {GenericRow.of(2, 20)}), null, 2));
        List<SchemaChange> changes = new ArrayList<>();
        changes.add(SchemaChange.dropColumn("items"));
        changes.add(SchemaChange.renameColumn("spare", "items"));
        if (sequence) {
            changes.add(SchemaChange.removeOption(function));
            catalog.alterTable(identifier(), changes, false);
            // Snapshot 3 has the replacement scalar but no sequence yet.
            write(getTable(identifier()), GenericRow.of(1, 4, 1));
            changes = new ArrayList<>();
            changes.add(SchemaChange.removeOption(rankFunction));
            changes.add(SchemaChange.setOption("sequence.field", "items,rank"));
            changes.add(SchemaChange.setOption("fields.default-aggregate-function", "first_value"));
        } else {
            changes.add(SchemaChange.setOption(function, "sum"));
        }
        catalog.alterTable(identifier(), changes, false);
        FileStoreTable current = getTable(identifier());
        write(current, GenericRow.of(1, 5, 1));
        write(current, GenericRow.of(1, 6, 1));

        Map<String, String> historical = Collections.singletonMap("scan.snapshot-id", "2");
        FileStoreTable old = current.copy(historical);
        assertThat(old.options().get(function)).isEqualTo("collect");
        assertThat(old.options())
                .containsEntry(rankFunction, "sum")
                .doesNotContainKey("sequence.field");
        assertThat(read(old).get(0).getArray(1).size()).isEqualTo(2);
        if (sequence) {
            Map<String, String> removal = Collections.singletonMap("sequence.field", null);
            Map<String, String> together = new HashMap<>(historical);
            together.putAll(removal);
            Map<String, String> intermediate = Collections.singletonMap("scan.snapshot-id", "3");
            FileStoreTable scalar = current.copy(intermediate);
            for (FileStoreTable copy :
                    Arrays.asList(
                            old.copy(removal),
                            current.copy(together),
                            current.copy(removal).copy(historical),
                            scalar.copy(together),
                            scalar.copy(removal).copy(historical),
                            current.copy(removal).copy(intermediate).copy(historical))) {
                assertThat(read(copy).get(0).getInt(3)).isEqualTo(3);
                assertThat(copy.options())
                        .containsEntry(rankFunction, "sum")
                        .doesNotContainKey("sequence.field");
                assertThat(copy.copyWithLatestSchema().options())
                        .doesNotContainKeys("sequence.field", rankFunction, function);
            }
        }
        Map<String, String> snapshot =
                Collections.singletonMap("scan.snapshot-id", sequence ? "5" : "4");
        for (FileStoreTable back :
                Arrays.asList(
                        old.copy(snapshot),
                        old.copyWithLatestSchema().copy(snapshot),
                        table.copyWithLatestSchema().copy(snapshot))) {
            if (sequence) {
                assertThat(back.options())
                        .containsEntry("sequence.field", "items,rank")
                        .doesNotContainKey(rankFunction)
                        .doesNotContainKey(function);
            }
            assertThat(read(back).get(0).getInt(1)).isEqualTo(sequence ? 6 : 11);
        }
    }

    @Test
    void testRenamedArrayKeepsItsOriginalAggregate() throws Exception {
        RowType element = DataTypes.ROW(DataTypes.FIELD(0, "k", DataTypes.INT()));
        catalog.createTable(
                identifier(),
                arraySchema(element).option("fields.items.aggregate-function", "collect").build(),
                false);
        FileStoreTable original = getTable(identifier());
        for (int k = 1; k <= 2; k++) {
            write(original, GenericRow.of(1, new GenericArray(new Object[] {GenericRow.of(k)})));
        }
        catalog.alterTable(identifier(), SchemaChange.renameColumn("items", "renamed"), false);
        FileStoreTable old =
                getTable(identifier()).copy(Collections.singletonMap("scan.snapshot-id", "2"));
        assertThat(read(old).get(0).getArray(1).size()).isEqualTo(2);
    }

    @Test
    void testMissingColumnBetweenSnapshots() throws Exception {
        String function = "fields.items.aggregate-function";
        RowType element = DataTypes.ROW(DataTypes.FIELD(0, "k", DataTypes.INT()));
        catalog.createTable(
                identifier(),
                arraySchema(element)
                        .option(function, "collect")
                        .column("spare", DataTypes.ARRAY(element))
                        .build(),
                false);
        FileStoreTable original = getTable(identifier());
        for (int k = 1; k <= 2; k++) {
            write(
                    original,
                    GenericRow.of(1, new GenericArray(new Object[] {GenericRow.of(k)}), null));
        }
        catalog.alterTable(
                identifier(),
                Arrays.asList(
                        SchemaChange.removeOption(function), SchemaChange.dropColumn("items")),
                false);
        write(getTable(identifier()), GenericRow.of(1, null));
        catalog.alterTable(
                identifier(),
                Arrays.asList(
                        SchemaChange.renameColumn("spare", "items"),
                        SchemaChange.setOption(function, "first_non_null_value")),
                false);
        FileStoreTable current = getTable(identifier());
        for (int k = 5; k <= 6; k++) {
            write(current, GenericRow.of(1, new GenericArray(new Object[] {GenericRow.of(k)})));
        }
        Map<String, String> gap = Collections.singletonMap("scan.snapshot-id", "3");
        FileStoreTable old =
                current.copy(gap).copy(Collections.singletonMap("scan.snapshot-id", "2"));
        assertThat(read(old).get(0).getArray(1).size()).isEqualTo(2);
        FileStoreTable missing = old.copy(gap);
        assertThat(missing.options()).doesNotContainKey(function);
        assertThat(read(missing)).hasSize(1);
        Map<String, String> latest = Collections.singletonMap("scan.snapshot-id", "5");
        FileStoreTable back = missing.copy(latest);
        InternalArray result = read(back).get(0).getArray(1);
        assertThat(result.size()).isEqualTo(1);
        assertThat(result.getRow(0, 1).getInt(0)).isEqualTo(5);

        FileStoreTable removed = old.copy(Collections.singletonMap(function, null));
        FileStoreTable overridden = removed.copyWithLatestSchema().copy(latest);
        assertThat(overridden.options()).doesNotContainKey(function);
        assertThat(read(overridden).get(0).getArray(1).getRow(0, 1).getInt(0)).isEqualTo(6);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testSequenceOverrideOnInheritedFunction(boolean persistedSequence) throws Exception {
        String defaultFunction = "fields.default-aggregate-function";
        RowType element = DataTypes.ROW(DataTypes.FIELD(0, "k", DataTypes.INT()));
        Schema.Builder schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("items", DataTypes.INT())
                        .column("spare", DataTypes.ARRAY(element))
                        .primaryKey("id")
                        .option("bucket", "1")
                        .option("write-only", "true")
                        .option("merge-engine", "aggregation")
                        .option(defaultFunction, "first_value");
        if (persistedSequence) {
            schema.option("sequence.field", "items");
        }
        catalog.createTable(identifier(), schema.build(), false);
        FileStoreTable original = getTable(identifier());
        write(original, GenericRow.of(1, 1, null));
        write(original, GenericRow.of(1, 2, null));
        Map<String, String> removal = Collections.singletonMap("sequence.field", null);
        assertThat(read(original.copy(removal)).get(0).getInt(1)).isEqualTo(1);
        List<SchemaChange> changes = new ArrayList<>();
        if (persistedSequence) {
            changes.add(SchemaChange.removeOption("sequence.field"));
        }
        changes.add(SchemaChange.dropColumn("items"));
        changes.add(SchemaChange.renameColumn("spare", "items"));
        changes.add(SchemaChange.setOption(defaultFunction, "last_value"));
        if (persistedSequence) {
            changes.add(SchemaChange.setOption("fields.items.aggregate-function", "first_value"));
        }
        catalog.alterTable(identifier(), changes, false);
        FileStoreTable current = getTable(identifier());
        Map<String, String> snapshot = Collections.singletonMap("scan.snapshot-id", "2");
        FileStoreTable historical = current.copy(snapshot);
        if (persistedSequence) {
            assertThat(historical.options()).doesNotContainKey("fields.items.aggregate-function");
            assertThat(read(historical).get(0).getInt(1)).isEqualTo(2);
            FileStoreTable runtime = current.copy(snapshot);
            runtime.coreOptions().toConfiguration().remove(CoreOptions.SEQUENCE_FIELD);
            ReadBuilder builder = runtime.newReadBuilder();
            List<Integer> items = new ArrayList<>();
            builder.newRead()
                    .createReader(builder.newScan().plan())
                    .forEachRemaining(row -> items.add(row.getInt(1)));
            assertThat(items).containsExactly(1);
        }
        Map<String, String> withoutSequence = new HashMap<>(snapshot);
        withoutSequence.putAll(removal);
        for (FileStoreTable table :
                Arrays.asList(
                        current.copy(withoutSequence),
                        historical.copy(removal),
                        current.copy(removal).copy(snapshot))) {
            assertThat(read(table).get(0).getInt(1)).isEqualTo(1);
        }
        Map<String, String> sequence = Collections.singletonMap("sequence.field", "items");
        Map<String, String> together = new HashMap<>(snapshot);
        together.putAll(sequence);
        for (FileStoreTable table :
                Arrays.asList(current.copy(together), current.copy(snapshot).copy(sequence))) {
            assertThat(read(table).get(0).getInt(1)).isEqualTo(2);
            FileStoreTable reset = table.copy(removal);
            assertThat(read(reset).get(0).getInt(1)).isEqualTo(1);
        }
    }

    @Test
    void testArrayReplacesStringWithDelimiter() throws Exception {
        String function = "fields.items.aggregate-function";
        String delimiter = "fields.items.list-agg-delimiter";
        RowType element = DataTypes.ROW(DataTypes.FIELD(0, "k", DataTypes.INT()));
        catalog.createTable(
                identifier(),
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("items", DataTypes.STRING())
                        .column("spare", DataTypes.ARRAY(element))
                        .primaryKey("id")
                        .option("bucket", "1")
                        .option("write-only", "true")
                        .option("merge-engine", "aggregation")
                        .option(function, "listagg")
                        .option(delimiter, "|")
                        .build(),
                false);
        FileStoreTable original = getTable(identifier());
        write(original, GenericRow.of(1, BinaryString.fromString("a"), null));
        write(original, GenericRow.of(1, BinaryString.fromString("b"), null));
        catalog.alterTable(
                identifier(),
                Arrays.asList(
                        SchemaChange.removeOption(delimiter),
                        SchemaChange.dropColumn("items"),
                        SchemaChange.renameColumn("spare", "items"),
                        SchemaChange.setOption(function, "collect")),
                false);
        FileStoreTable old =
                getTable(identifier()).copy(Collections.singletonMap("scan.snapshot-id", "2"));
        assertThat(read(old).get(0).getString(1).toString()).isEqualTo("a|b");
    }

    private List<Integer> values(FileStoreTable table) throws Exception {
        // Read this instance directly so runtime-only overrides survive.
        ReadBuilder builder = table.newReadBuilder();
        List<Integer> values = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                builder.newRead().createReader(builder.newScan().plan())) {
            reader.forEachRemaining(
                    row -> {
                        InternalArray array = row.getArray(1);
                        for (int i = 0; i < array.size(); i++) {
                            values.add(array.getRow(i, 3).getInt(2));
                        }
                    });
        }
        return values;
    }

    private static Schema.Builder arraySchema(RowType element) {
        return Schema.newBuilder()
                .column("id", DataTypes.INT())
                .column("items", DataTypes.ARRAY(element))
                .primaryKey("id")
                .option("bucket", "1")
                .option("file.format", "parquet")
                .option("write-only", "true")
                .option("merge-engine", "aggregation");
    }
}
