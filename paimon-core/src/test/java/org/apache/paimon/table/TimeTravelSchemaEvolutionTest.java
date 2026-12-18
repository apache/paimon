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
import org.apache.paimon.FileStore;
import org.apache.paimon.Snapshot;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.Blob;
import org.apache.paimon.data.BlobDescriptor;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.serializer.InternalRowSerializer;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.operation.FileStoreWrite;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.PostponeFixedBucketWriteBuilder;
import org.apache.paimon.table.sink.TableWriteImpl;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.PostponeMergeReadBuilder;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowKind;
import org.apache.paimon.utils.InstantiationUtil;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;
import static org.assertj.core.api.SoftAssertions.assertSoftly;

/** Tests for time travel across schema changes. */
public class TimeTravelSchemaEvolutionTest extends TableTestBase {

    @ParameterizedTest
    @MethodSource("columnDirectives")
    public void testTimeTravelAfterAddingColumn(String directive, String optionKey)
            throws Exception {
        catalog.createTable(identifier(), schemaBuilder(directive, true).build(), false);
        FileStoreTable table = getTableDefault();
        write(table, GenericRow.of(1, null));
        table.createTag("before_add", 1);
        TableSchema historicalSchema = table.schemaManager().schema(table.schema().id());

        // A second snapshot shares the old schema, so checking only schema ID is insufficient.
        write(table, GenericRow.of(2, null));
        catalog.alterTable(
                identifier(),
                SchemaChange.addColumn("payload_v2", sourceType(directive), directive, null),
                false);
        table = getTableDefault();
        write(table, GenericRow.of(3, null, null));
        TableSchema latestSchema = table.schema();
        table = table.copy(Collections.singletonMap(CoreOptions.READ_BATCH_SIZE.key(), "32"));
        FileStoreTable historicalTable =
                table.copy(Collections.singletonMap(CoreOptions.SCAN_VERSION.key(), "before_add"));
        assertHistoricalTable(historicalTable, historicalSchema);
        assertThat(historicalTable.options())
                .containsEntry(optionKey, "payload")
                .containsEntry(CoreOptions.READ_BATCH_SIZE.key(), "32")
                .containsEntry(CoreOptions.SCAN_TAG_NAME.key(), "before_add");

        assertThat(read(table, new int[] {0}))
                .extracting(row -> row.getInt(0))
                .containsExactlyInAnyOrder(1, 2, 3);
        assertThat(getTableDefault().schema()).isEqualTo(latestSchema);
        assertThat(table.schemaManager().schema(historicalSchema.id())).isEqualTo(historicalSchema);
    }

    @Test
    public void testTimeTravelBeforeFirstVectorColumn() throws Exception {
        String directive = "__VECTOR_FIELD;3";
        catalog.createTable(identifier(), schemaBuilder(directive, false).build(), false);
        FileStoreTable table = getTableDefault();
        write(table, GenericRow.of(1));
        TableSchema historicalSchema = table.schema();
        catalog.alterTable(
                identifier(),
                SchemaChange.addColumn("payload", sourceType(directive), directive, null),
                false);
        table = getTableDefault();
        write(table, GenericRow.of(2, null));

        FileStoreTable historicalTable =
                table.copy(Collections.singletonMap(CoreOptions.SCAN_SNAPSHOT_ID.key(), "1"));
        assertHistoricalTable(historicalTable, historicalSchema);
        assertThat(historicalTable.options()).doesNotContainKey(CoreOptions.VECTOR_FIELD.key());
    }

    @Test
    public void testTimeTravelAfterDroppingDescriptorColumn() throws Exception {
        String directive = "__BLOB_DESCRIPTOR_FIELD";
        catalog.createTable(identifier(), schemaBuilder(directive, true).build(), false);
        FileStoreTable table = getTableDefault();
        byte[] bytes = new byte[] {1, 2, 3};
        java.nio.file.Path externalFile = tempPath.resolve("payload.bin");
        Files.write(externalFile, bytes);
        BlobDescriptor descriptor = new BlobDescriptor(externalFile.toString(), 0, bytes.length);
        write(
                table,
                GenericRow.of(1, Blob.fromFile(table.fileIO(), descriptor.uri(), 0, bytes.length)));
        TableSchema historicalSchema = table.schema();
        catalog.alterTable(identifier(), SchemaChange.dropColumn("payload"), false);
        table = getTableDefault();
        write(table, GenericRow.of(2));
        assertThat(table.options()).doesNotContainKey(CoreOptions.BLOB_DESCRIPTOR_FIELD.key());

        FileStoreTable historicalTable =
                table.copy(Collections.singletonMap(CoreOptions.SCAN_SNAPSHOT_ID.key(), "1"));
        assertHistoricalTable(historicalTable, historicalSchema);
        assertThat(historicalTable.options())
                .containsEntry(CoreOptions.BLOB_DESCRIPTOR_FIELD.key(), "payload");
        // The old column must still be read as an inline descriptor, not a managed .blob column.
        List<InternalRow> rows = read(historicalTable);
        assertThat(rows).hasSize(1);
        assertThat(rows.get(0).getBlob(1).toDescriptor()).isEqualTo(descriptor);
        assertThat(rows.get(0).getBlob(1).toData()).isEqualTo(bytes);
    }

    @Test
    public void testTimeTravelWithLegacyDescriptorOption() throws Exception {
        String legacyKey = "blob.stored-descriptor-fields";
        Schema schema =
                schemaBuilder("__BLOB_DESCRIPTOR_FIELD", false)
                        .column("payload", DataTypes.BLOB())
                        .option(legacyKey, "payload")
                        .build();
        catalog.createTable(identifier(), schema, false);
        FileStoreTable table = getTableDefault();
        write(table, GenericRow.of(1, null));
        TableSchema historicalSchema = table.schema();
        catalog.alterTable(
                identifier(),
                SchemaChange.addColumn(
                        "payload_v2", DataTypes.BYTES(), "__BLOB_DESCRIPTOR_FIELD", null),
                false);
        table = getTableDefault();
        assertThat(table.options())
                .containsEntry(CoreOptions.BLOB_DESCRIPTOR_FIELD.key(), "payload,payload_v2")
                .doesNotContainKey(legacyKey);

        FileStoreTable historicalTable =
                table.copy(Collections.singletonMap(CoreOptions.SCAN_SNAPSHOT_ID.key(), "1"));
        assertHistoricalTable(historicalTable, historicalSchema);
        assertThat(historicalTable.options())
                .containsEntry(legacyKey, "payload")
                .doesNotContainKey(CoreOptions.BLOB_DESCRIPTOR_FIELD.key());
        assertThat(historicalTable.coreOptions().blobDescriptorField()).containsExactly("payload");
    }

    @Test
    public void testTimeTravelBeforeLegacyDescriptorOption() throws Exception {
        catalog.createTable(
                identifier(), schemaBuilder("__BLOB_DESCRIPTOR_FIELD", false).build(), false);
        FileStoreTable table = getTableDefault();
        write(table, GenericRow.of(1));
        TableSchema historicalSchema = table.schema();
        catalog.alterTable(
                identifier(), SchemaChange.addColumn("payload", DataTypes.BLOB()), false);
        catalog.alterTable(
                identifier(),
                SchemaChange.setOption("blob.stored-descriptor-fields", "payload"),
                false);
        table = getTableDefault();
        FileStoreTable historicalTable =
                table.copy(Collections.singletonMap(CoreOptions.SCAN_SNAPSHOT_ID.key(), "1"));
        assertHistoricalTable(historicalTable, historicalSchema);
        assertThat(historicalTable.options()).doesNotContainKey("blob.stored-descriptor-fields");
        assertThat(historicalTable.coreOptions().blobDescriptorField()).isEmpty();
    }

    @Test
    public void testExplicitVectorOptionsArePreserved() throws Exception {
        String directive = "__VECTOR_FIELD;3";
        catalog.createTable(identifier(), schemaBuilder(directive, true).build(), false);
        FileStoreTable table = getTableDefault();
        write(table, GenericRow.of(1, null));

        Map<String, String> queryOptions = new HashMap<>();
        queryOptions.put(CoreOptions.SCAN_SNAPSHOT_ID.key(), "1");
        queryOptions.put(CoreOptions.VECTOR_FIELD.key(), "missing");
        assertThatThrownBy(() -> table.copy(queryOptions).newScan())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Some of the columns specified as vector-field are unknown.");

        queryOptions.put(CoreOptions.VECTOR_FIELD.key(), null);
        FileStoreTable historicalTable = table.copy(queryOptions);
        assertThat(historicalTable.options()).doesNotContainKey(CoreOptions.VECTOR_FIELD.key());

        // A later copy must not restore a field option explicitly removed by an earlier copy.
        Map<String, String> readOptions =
                Collections.singletonMap(CoreOptions.READ_BATCH_SIZE.key(), "32");
        assertThat(historicalTable.copy(readOptions).options())
                .doesNotContainKey(CoreOptions.VECTOR_FIELD.key());
        assertThat(
                        table.copyWithoutTimeTravel(
                                        Collections.singletonMap(
                                                CoreOptions.VECTOR_FIELD.key(), null))
                                .copy(
                                        Collections.singletonMap(
                                                CoreOptions.SCAN_SNAPSHOT_ID.key(), "1"))
                                .options())
                .doesNotContainKey(CoreOptions.VECTOR_FIELD.key());
    }

    @ParameterizedTest
    @CsvSource({"ts, event_time", "amount, total", "tax, vat"})
    public void testTimeTravelAfterSequenceGroupRename(String from, String to) throws Exception {
        Schema schema =
                partialUpdateSchema()
                        .option(CoreOptions.SEQUENCE_FIELD.key(), "ts")
                        .option("fields.ts.sequence-group.sort-order", "descending")
                        .option("partial-update.remove-record-on-sequence-group", "ts")
                        .build();
        catalog.createTable(identifier(), schema, false);
        FileStoreTable table = getTableDefault();
        write(table, GenericRow.of(1, 100, 7, 9));
        table.createTag("before", 1);
        alter(SchemaChange.renameColumn(from, to));

        FileStoreTable current = getTableDefault();
        for (String version : Arrays.asList("1", "before")) {
            FileStoreTable historical = atVersion(current, version);
            assertThat(historical.rowType()).isEqualTo(table.rowType());
            assertThat(read(historical)).containsExactly(GenericRow.of(1, 100, 7, 9));
            assertThat(historical.options())
                    .containsEntry(CoreOptions.SEQUENCE_FIELD.key(), "ts")
                    .containsEntry("fields.ts.sequence-group.sort-order", "descending")
                    .containsEntry("partial-update.remove-record-on-sequence-group", "ts");
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"2", "before"})
    public void testTimeTravelAfterSwappingSequenceGroupColumns(String version) throws Exception {
        Schema schema =
                partialUpdateSchema().option("fields.amount.aggregate-function", "sum").build();
        catalog.createTable(identifier(), schema, false);
        FileStoreTable table = getTableDefault();
        write(table, GenericRow.of(1, 100, 7, 9));
        write(table, GenericRow.of(1, 101, 5, 1));
        table.createTag("before", 2);

        // Both names still exist, but the current "tax" is the historical "amount".
        swapColumns("amount", "tax");
        FileStoreTable current = getTableDefault();
        assertThat(read(current, new int[] {2, 3})).containsExactly(GenericRow.of(12, 1));
        FileStoreTable historical = atVersion(current, version);
        assertThat(historical.rowType()).isEqualTo(table.rowType());
        List<InternalRow> rows = read(historical);
        List<InternalRow> amounts = read(historical, new int[] {2});
        assertSoftly(
                softly -> {
                    softly.assertThat(rows).containsExactly(GenericRow.of(1, 101, 12, 1));
                    softly.assertThat(amounts).containsExactly(GenericRow.of(12));
                });
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testTimeTravelAfterReplacingTableWithPartialUpdate(boolean aggregate)
            throws Exception {
        Schema.Builder original =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("ts", DataTypes.INT())
                        .column("amount", DataTypes.INT())
                        .column("tax", DataTypes.INT())
                        .primaryKey("id")
                        .option(CoreOptions.BUCKET.key(), "1");
        // REPLACE TABLE assigns the old field ID of amount to fee.
        Schema.Builder replacement =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("ts", DataTypes.INT())
                        .column("fee", DataTypes.INT())
                        .column("amount", DataTypes.INT())
                        .column("tax", DataTypes.INT())
                        .primaryKey("id")
                        .option(CoreOptions.BUCKET.key(), "1")
                        .option(CoreOptions.MERGE_ENGINE.key(), "partial-update")
                        .option("fields.ts.sequence-group", "amount");
        if (aggregate) {
            original.option(CoreOptions.MERGE_ENGINE.key(), "aggregation")
                    .option("fields.amount.aggregate-function", "sum");
            replacement.option("fields.amount.aggregate-function", "sum");
        }

        catalog.createTable(identifier(), original.build(), false);
        FileStoreTable table = getTableDefault();
        write(table, GenericRow.of(1, 100, 7, 9));
        write(table, GenericRow.of(1, 101, aggregate ? 5 : null, 1));
        table.createTag("before", 2);
        catalog.replaceTable(identifier(), replacement.build(), false);

        FileStoreTable current = getTableDefault();
        Integer expected = aggregate ? 12 : null;
        for (String version : Arrays.asList("2", "before")) {
            FileStoreTable historical = atVersion(current, version);
            assertThat(historical.rowType()).isEqualTo(table.rowType());
            assertThat(read(historical)).containsExactly(GenericRow.of(1, 101, expected, 1));
            assertThat(read(historical, new int[] {2})).containsExactly(GenericRow.of(expected));
        }
    }

    @Test
    public void testTimeTravelPreservesOverridesAndUnrelatedGroups() throws Exception {
        String function = "fields.amount.aggregate-function";
        writeTwoGroups(function);
        alter(SchemaChange.renameColumn("amount", "total"));
        alter(
                SchemaChange.removeOption("fields.ts.sequence-group"),
                SchemaChange.setOption("fields.total.aggregate-function", "last_non_null_value"),
                SchemaChange.setOption("fields.tax.aggregate-function", "max"));

        FileStoreTable current = getTableDefault();
        Map<String, String> scan =
                Collections.singletonMap(CoreOptions.SCAN_SNAPSHOT_ID.key(), "2");
        // total has left its group, but its old name amount still needs the original SUM.
        // The other group still uses the current MAX, even on the old snapshot.
        assertThat(read(current.copy(scan)))
                .extracting(r -> r.getInt(2), r -> r.getInt(3))
                .containsExactly(tuple(12, 9));

        Map<String, String> overrides = new HashMap<>(scan);
        overrides.put(function, "max");
        assertThat(read(current.copy(overrides), new int[] {2})).containsExactly(GenericRow.of(7));

        FileStoreTable withoutSum =
                current.copyWithoutTimeTravel(Collections.singletonMap(function, null));
        assertThat(read(withoutSum.copy(scan), new int[] {2})).containsExactly(GenericRow.of(5));
    }

    @Test
    public void testTimeTravelRestoresSequenceFieldSortOrder() throws Exception {
        String sequence = CoreOptions.SEQUENCE_FIELD.key();
        String order = CoreOptions.SEQUENCE_FIELD_SORT_ORDER.key();
        catalog.createTable(
                identifier(), partialUpdateSchema().option(sequence, "ts").build(), false);
        FileStoreTable table = getTableDefault();
        write(table, GenericRow.of(1, 100, 7, 9));
        write(table, GenericRow.of(1, 101, 5, 1));
        table.createTag("before", 2);

        alter(SchemaChange.renameColumn("ts", "event_time"));
        alter(
                SchemaChange.removeOption("fields.event_time.sequence-group"),
                SchemaChange.setOption(sequence, "amount"),
                SchemaChange.setOption(order, "descending"));

        // Both ts ASC and amount DESC put the second row last. Using ts DESC takes tax from row 1.
        FileStoreTable current = getTableDefault();
        assertThat(read(current)).containsExactly(GenericRow.of(1, 101, 5, 1));
        for (String version : Arrays.asList("2", "before")) {
            FileStoreTable historical = atVersion(current, version);
            assertThat(read(historical)).containsExactly(GenericRow.of(1, 101, 5, 1));
            assertThat(read(historical, new int[] {3})).containsExactly(GenericRow.of(1));
        }

        Map<String, String> overrides = new HashMap<>();
        overrides.put(CoreOptions.SCAN_SNAPSHOT_ID.key(), "2");
        overrides.put(order, "descending");
        assertThat(read(current.copy(overrides), new int[] {3})).containsExactly(GenericRow.of(9));
    }

    @Test
    public void testTimeTravelRestoresSequenceFieldWithoutLaterAggregation() throws Exception {
        String sequence = CoreOptions.SEQUENCE_FIELD.key();
        Schema schema =
                partialUpdateSchema()
                        .option("fields.ts.sequence-group", "amount,tax")
                        .option(sequence, "tax")
                        .build();
        catalog.createTable(identifier(), schema, false);
        FileStoreTable table = getTableDefault();
        write(table, GenericRow.of(1, 100, 7, 9));
        write(table, GenericRow.of(1, 101, 5, 1));

        swapColumns("ts", "amount");
        alter(
                SchemaChange.setOption(sequence, "amount"),
                SchemaChange.setOption("fields.tax.aggregate-function", "max"));

        // The group still orders tax by the same field ID, but tax used to order the whole row.
        FileStoreTable current = getTableDefault();
        assertThat(read(current, new int[] {3})).containsExactly(GenericRow.of(9));
        Map<String, String> scan =
                Collections.singletonMap(CoreOptions.SCAN_SNAPSHOT_ID.key(), "2");
        FileStoreTable historical = current.copy(scan);
        assertThat(read(historical, new int[] {0})).containsExactly(GenericRow.of(1));
        assertThat(read(historical, new int[] {3})).containsExactly(GenericRow.of(1));

        // Removing the sequence field must retain MAX regardless of when the snapshot is selected.
        Map<String, String> removeSequence = Collections.singletonMap(sequence, null);
        Map<String, String> overrides = new HashMap<>(scan);
        overrides.putAll(removeSequence);
        for (FileStoreTable copy :
                Arrays.asList(
                        current.copy(overrides),
                        historical.copy(removeSequence),
                        current.copy(removeSequence).copy(scan))) {
            assertThat(read(copy, new int[] {3})).containsExactly(GenericRow.of(9));
            assertThat(read(copy)).containsExactly(GenericRow.of(1, 101, 5, 9));
            assertThat(copy.options())
                    .doesNotContainKey(sequence)
                    .containsEntry("fields.tax.aggregate-function", "max");
        }
    }

    @Test
    public void testTimeTravelAfterReplacingSequenceGroupWithSequenceField() throws Exception {
        String function = "fields.amount.aggregate-function";
        String sequence = CoreOptions.SEQUENCE_FIELD.key();
        Schema schema = partialUpdateSchema().option(function, "max").build();
        catalog.createTable(identifier(), schema, false);
        FileStoreTable table = getTableDefault();
        write(table, GenericRow.of(1, 100, 7, 9));
        write(table, GenericRow.of(1, 101, 5, 1));
        table.createTag("before", 2);

        alter(SchemaChange.renameColumn("ts", "event_time"));
        alter(
                SchemaChange.removeOption("fields.event_time.sequence-group"),
                SchemaChange.removeOption(function),
                SchemaChange.setOption(sequence, "amount"));

        FileStoreTable current = getTableDefault();
        FileStoreTable withoutMax =
                current.copyWithoutTimeTravel(Collections.singletonMap(function, null));
        for (String version : Arrays.asList("2", "before")) {
            Map<String, String> scan =
                    Collections.singletonMap(CoreOptions.SCAN_VERSION.key(), version);
            FileStoreTable historical = current.copy(scan);
            assertThat(read(historical, new int[] {0})).containsExactly(GenericRow.of(1));
            assertThat(read(historical)).containsExactly(GenericRow.of(1, 101, 7, 1));
            // Explicitly removing MAX leaves no conflict with the current sequence field.
            assertThat(withoutMax.copy(scan).options()).containsEntry(sequence, "amount");
        }
        assertThat(read(current)).containsExactly(GenericRow.of(1, 100, 7, 9));
    }

    @Test
    public void testTimeTravelAfterReplacingSequenceGroupWithRowDeletion() throws Exception {
        catalog.createTable(identifier(), partialUpdateSchema().build(), false);
        FileStoreTable table = getTableDefault();
        write(table, GenericRow.of(1, 101, 7, 9));
        write(table, GenericRow.of(1, 100, 5, 1));
        alter(SchemaChange.renameColumn("amount", "total"));
        alter(
                SchemaChange.removeOption("fields.ts.sequence-group"),
                SchemaChange.setOption(
                        CoreOptions.PARTIAL_UPDATE_REMOVE_RECORD_ON_DELETE.key(), "true"));

        FileStoreTable current = getTableDefault();
        write(current, GenericRow.ofKind(RowKind.DELETE, 1, 100, 5, 1));
        FileStoreTable historical = atVersion(current, "2");
        assertThat(read(historical, new int[] {2})).containsExactly(GenericRow.of(7));
        assertThat(read(current)).isEmpty();

        // A scan option on the compaction job must not change how it merges the latest files.
        compact(InstantiationUtil.clone(historical), BinaryRow.EMPTY_ROW, 0);
        assertThat(current.latestSnapshot().get().commitKind())
                .isEqualTo(Snapshot.CommitKind.COMPACT);
        assertThat(read(getTableDefault())).isEmpty();
        assertThat(read(historical, new int[] {2})).containsExactly(GenericRow.of(7));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testCompactionAfterRemovingRenamedSequenceGroup(boolean clearScan)
            throws Exception {
        catalog.createTable(identifier(), partialUpdateSchema().build(), false);
        write(getTableDefault(), GenericRow.of(1, 100, 7, 9));
        alter(SchemaChange.renameColumn("amount", "total"));
        alter(SchemaChange.removeOption("fields.ts.sequence-group"));

        FileStoreTable current = getTableDefault();
        // Outside the group a null update preserves the previous value.
        write(current, GenericRow.of(1, 101, null, 1));
        GenericRow expected = GenericRow.of(1, 101, 7, 1);
        assertThat(read(current)).containsExactly(expected);
        String snapshot = CoreOptions.SCAN_SNAPSHOT_ID.key();
        FileStoreTable table = current.copy(Collections.singletonMap(snapshot, "1"));
        if (clearScan) {
            Map<String, String> reset = new HashMap<>();
            reset.put(snapshot, null);
            reset.put(CoreOptions.SCAN_MODE.key(), "latest-full");
            table = table.copy(reset);
            assertThat(table.rowType()).isEqualTo(current.rowType());
            assertThat(read(table)).containsExactly(expected);
        }

        compact(table, BinaryRow.EMPTY_ROW, 0);
        assertThat(current.latestSnapshot().get().commitKind())
                .isEqualTo(Snapshot.CommitKind.COMPACT);
        assertThat(read(getTableDefault())).containsExactly(expected);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testCompactionAfterChangingDefaultAggregation(boolean refresh) throws Exception {
        String function = CoreOptions.FIELDS_DEFAULT_AGG_FUNC.key();
        writeTwoGroups(function);
        getTableDefault().createTag("before", 2);
        alter(SchemaChange.renameColumn("amount", "total"));

        Map<String, String> scan = new HashMap<>();
        scan.put(CoreOptions.SCAN_VERSION.key(), "before");
        scan.put(CoreOptions.SCAN_MODE.key(), "from-snapshot");
        FileStoreTable historical = getTableDefault().copy(scan);
        alter(SchemaChange.setOption(function, "max"));
        compact(refresh ? historical.copyWithLatestSchema() : historical, BinaryRow.EMPTY_ROW, 0);

        // The tag still uses SUM, while the compacted files must contain the current MAX.
        assertThat(read(historical, new int[] {2})).containsExactly(GenericRow.of(12));
        assertThat(read(getTableDefault(), new int[] {2})).containsExactly(GenericRow.of(7));
    }

    @Test
    public void testCompactionThroughHistoricalStore() throws Exception {
        catalog.createTable(identifier(), partialUpdateSchema().build(), false);
        write(getTableDefault(), GenericRow.of(1, 100, 7, 9), GenericRow.of(2, 100, 8, 9));
        alter(SchemaChange.renameColumn("amount", "total"));
        // Initialize the store before the merge rules change, then create its writer afterwards.
        FileStoreTable historical = atSnapshot("1");
        FileStore<?> historicalStore = historical.store();

        alter(
                SchemaChange.removeOption("fields.ts.sequence-group"),
                SchemaChange.setOption(
                        CoreOptions.PARTIAL_UPDATE_REMOVE_RECORD_ON_DELETE.key(), "true"));
        FileStoreTable current = getTableDefault();
        write(
                current,
                GenericRow.of(1, 101, null, 1),
                GenericRow.ofKind(RowKind.DELETE, 2, null, null, null));
        GenericRow expected = GenericRow.of(1, 101, 7, 1);
        assertThat(read(current)).containsExactly(expected);

        String user = "compact";
        FileStoreWrite<?> writer = historicalStore.newWrite(user);
        try (BatchTableCommit commit = historical.newCommit(user)) {
            writer.compact(BinaryRow.EMPTY_ROW, 0, true);
            commit.commit(writer.prepareCommit(true, BatchWriteBuilder.COMMIT_IDENTIFIER));
        } finally {
            writer.close();
        }

        assertThat(current.latestSnapshot().get().commitKind())
                .isEqualTo(Snapshot.CommitKind.COMPACT);
        assertThat(read(getTableDefault())).containsExactly(expected);
        assertThat(read(historical, new int[] {2}))
                .extracting(row -> row.getInt(0))
                .containsExactlyInAnyOrder(7, 8);
    }

    @Test
    public void testWriteThroughHistoricalSchemaAfterReorderingColumns() throws Exception {
        catalog.createTable(identifier(), partialUpdateSchema().build(), false);
        write(getTableDefault(), GenericRow.of(1, 100, 7, 9));
        alter(SchemaChange.renameColumn("amount", "total"));
        FileStoreTable historical = atSnapshot("1");
        alter(
                SchemaChange.removeOption("fields.ts.sequence-group"),
                SchemaChange.updateColumnPosition(SchemaChange.Move.last("total")));

        write(getTableDefault(), GenericRow.of(1, 101, 1, null));
        // The historical writer still accepts (id, ts, amount, tax).
        write(historical, GenericRow.of(2, 110, 88, 77));
        compact(historical, BinaryRow.EMPTY_ROW, 0);
        assertThat(read(getTableDefault()))
                .containsExactlyInAnyOrder(
                        GenericRow.of(1, 101, 1, 7), GenericRow.of(2, 110, 77, 88));
        assertThat(read(historical)).containsExactly(GenericRow.of(1, 100, 7, 9));
    }

    @Test
    public void testHistoricalRescalePreservesBucketCountForKeyLookup() throws Exception {
        FileStoreTable historical = historicalTableForRescale("4");
        // Spark rescale overrides the bucket count on a schema copy before overwriting the table.
        Map<String, String> options = new HashMap<>(historical.options());
        options.put(CoreOptions.BUCKET.key(), "1");
        overwrite(historical.copy(historical.schema().copy(options)), read(historical));

        FileStoreTable current = getTableDefault();
        ReadBuilder lookup =
                current.newReadBuilder()
                        .withFilter(new PredicateBuilder(current.rowType()).equal(0, 3));
        List<Integer> ids = new ArrayList<>();
        lookup.newRead()
                .executeFilter()
                .createReader(lookup.newScan().plan())
                .forEachRemaining(row -> ids.add(row.getInt(0)));
        assertThat(ids).containsExactly(3);
    }

    @Test
    public void testHistoricalWriteRejectsStaleBucketCount() throws Exception {
        FileStoreTable historical = historicalTableForRescale("1");
        alter(SchemaChange.setOption(CoreOptions.BUCKET.key(), "4"));
        FileStoreTable current = getTableDefault();
        overwrite(current, read(current));

        assertThatThrownBy(() -> write(historical, GenericRow.of(3, 101, 5, 1)))
                .hasMessageContaining("new bucket num 1")
                .hasMessageContaining("previous bucket num is 4");
        assertThat(historical.copyWithLatestSchema().coreOptions().bucket()).isEqualTo(4);
    }

    private FileStoreTable historicalTableForRescale(String buckets) throws Exception {
        Schema schema =
                partialUpdateSchema()
                        .option(CoreOptions.BUCKET.key(), buckets)
                        .option("fields.amount.aggregate-function", "sum")
                        .build();
        catalog.createTable(identifier(), schema, false);
        write(getTableDefault(), GenericRow.of(2, 100, 20, 7), GenericRow.of(3, 100, 30, 9));
        swapColumns("amount", "tax");
        return atVersion(getTableDefault(), "1");
    }

    private void swapColumns(String first, String second) throws Exception {
        alter(SchemaChange.renameColumn(first, "tmp"));
        alter(SchemaChange.renameColumn(second, first));
        alter(SchemaChange.renameColumn("tmp", second));
    }

    private static void overwrite(FileStoreTable table, List<InternalRow> rows) throws Exception {
        BatchWriteBuilder builder = table.newBatchWriteBuilder().withOverwrite();
        try (BatchTableWrite writer = builder.newWrite();
                BatchTableCommit commit = builder.newCommit()) {
            for (InternalRow row : rows) {
                writer.write(row);
            }
            commit.commit(writer.prepareCommit());
        }
    }

    @Test
    public void testHistoricalPostponeBucketWriteAfterReorderingColumns() throws Exception {
        createRenamedPostponeTable();
        FileStoreTable historical = atSnapshot("1");
        // Open the store before the reorder. The writer must pick up the new column order.
        historical.store();
        alter(SchemaChange.updateColumnPosition(SchemaChange.Move.last("total")));

        write(historical, GenericRow.of(2, 110, 88, 77), GenericRow.of(3, 120, 66, 55));

        FileStoreTable current = getTableDefault();
        PostponeMergeReadBuilder builder = PostponeMergeReadBuilder.create(current, null).get();
        List<DataSplit> splits = builder.plan().postponeSplits();
        assertThat(splits).hasSize(1);
        DataSplit split = splits.get(0);
        assertThat(split.dataFiles())
                .extracting(DataFileMeta::schemaId)
                .containsOnly(current.schema().id());

        InternalRowSerializer serializer = new InternalRowSerializer(current.rowType());
        List<InternalRow> rows = new ArrayList<>();
        builder.newRead()
                .createPostponeReader(split)
                .forEachRemaining(kv -> rows.add(serializer.copy(kv.value())));
        assertThat(rows)
                .containsExactlyInAnyOrder(
                        GenericRow.of(2, 110, 77, 88), GenericRow.of(3, 120, 55, 66));
    }

    @Test
    public void testHistoricalPostponeFixedBucketWriteAfterReorderingColumns() throws Exception {
        createRenamedPostponeTable();
        alter(SchemaChange.updateColumnPosition(SchemaChange.Move.last("total")));
        FileStoreTable historical = atSnapshot("1");
        writeFixedBucket(historical, GenericRow.of(2, 110, 88, 77));
        assertThat(read(getTableDefault()))
                .containsExactlyInAnyOrder(
                        GenericRow.of(1, 100, 9, 7), GenericRow.of(2, 110, 77, 88));
    }

    private void createRenamedPostponeTable() throws Exception {
        catalog.createTable(
                identifier(),
                partialUpdateSchema().option(CoreOptions.BUCKET.key(), "-2").build(),
                false);
        // Keep the original row in a real bucket so only the historical write goes to bucket -2.
        writeFixedBucket(getTableDefault(), GenericRow.of(1, 100, 7, 9));
        alter(SchemaChange.renameColumn("amount", "total"));
    }

    private static void writeFixedBucket(FileStoreTable table, GenericRow row) throws Exception {
        PostponeFixedBucketWriteBuilder builder = table.newPostponeFixedBucketWriteBuilder();
        try (TableWriteImpl<?> writer = builder.newWrite();
                BatchTableCommit commit = builder.newCommit()) {
            writer.writeAndReturn(row, 0, 1);
            commit.commit(writer.prepareCommit());
        }
    }

    @Test
    public void testTimeTravelAfterReassigningSequenceGroups() throws Exception {
        writeTwoGroups("fields.amount.aggregate-function");
        alter(SchemaChange.renameColumn("ts", "event_time"));
        alter(
                SchemaChange.setOption("fields.event_time.sequence-group", "tax"),
                SchemaChange.setOption("fields.other_ts.sequence-group", "amount"),
                SchemaChange.removeOption("fields.amount.aggregate-function"),
                SchemaChange.setOption("fields.tax.aggregate-function", "sum"));

        FileStoreTable historical =
                getTableDefault()
                        .copy(Collections.singletonMap(CoreOptions.SCAN_VERSION.key(), "2"));
        assertThat(read(historical))
                .extracting(r -> r.getInt(2), r -> r.getInt(3))
                .containsExactly(tuple(12, 1));
    }

    @Test
    public void testTimeTravelAfterMovingDefaultSumToRenamedColumn() throws Exception {
        String defaultFunction = CoreOptions.FIELDS_DEFAULT_AGG_FUNC.key();
        writeTwoGroups(defaultFunction);
        alter(
                SchemaChange.removeOption(defaultFunction),
                SchemaChange.setOption("fields.amount.aggregate-function", "sum"));
        alter(SchemaChange.renameColumn("amount", "total"));

        FileStoreTable current = getTableDefault();
        Map<String, String> scan = Collections.singletonMap(CoreOptions.SCAN_VERSION.key(), "2");
        FileStoreTable historical = current.copy(scan);
        // Both schemas sum the same field, but only the old one uses the table default.
        assertThat(read(historical))
                .extracting(r -> r.getInt(2), r -> r.getInt(3))
                .containsExactly(tuple(12, 1));

        Map<String, String> overrides = new HashMap<>(scan);
        overrides.put(defaultFunction, "max");
        assertThat(read(current.copy(overrides), new int[] {2})).containsExactly(GenericRow.of(7));
        FileStoreTable changed = historical.copy(Collections.singletonMap(defaultFunction, "max"));
        assertThat(read(changed, new int[] {2})).containsExactly(GenericRow.of(7));
    }

    @ParameterizedTest
    @ValueSource(strings = {"amount", "ts"})
    public void testTimeTravelKeepsAggregationOfUnchangedGroupMember(String swapWithFee)
            throws Exception {
        Schema schema =
                partialUpdateSchema()
                        .column("fee", DataTypes.INT())
                        .option("fields.ts.sequence-group", "amount,tax,fee")
                        .build();
        catalog.createTable(identifier(), schema, false);
        FileStoreTable table = getTableDefault();
        write(table, GenericRow.of(1, 100, 7, 9, 2));
        write(table, GenericRow.of(1, 101, 5, 1, 3));
        swapColumns(swapWithFee, "fee");
        alter(SchemaChange.setOption("fields.tax.aggregate-function", "max"));

        // The same field ID still orders tax, even when its name changes from ts to fee.
        FileStoreTable historical = atSnapshot("2");
        assertThat(read(historical, new int[] {3})).containsExactly(GenericRow.of(9));
    }

    @Test
    public void testTimeTravelThroughIntermediateSchemaAndBackToLatest() throws Exception {
        writeTwoGroups("fields.amount.aggregate-function");
        alter(SchemaChange.setOption("fields.amount.aggregate-function", "max"));
        write(getTableDefault(), GenericRow.of(2, 100, 9, 4, 100));
        alter(SchemaChange.renameColumn("amount", "total"));

        FileStoreTable current = getTableDefault();
        String snapshot = CoreOptions.SCAN_SNAPSHOT_ID.key();
        FileStoreTable intermediate =
                InstantiationUtil.clone(current.copy(Collections.singletonMap(snapshot, "3")));
        Map<String, String> scan = Collections.singletonMap(snapshot, "2");
        for (FileStoreTable source : Arrays.asList(current, intermediate)) {
            assertThat(read(source.copy(scan), new int[] {2})).containsExactly(GenericRow.of(12));
        }

        Map<String, String> clearScan = new HashMap<>();
        clearScan.put(snapshot, null);
        clearScan.put(CoreOptions.SCAN_MODE.key(), null);
        FileStoreTable latest = current.copy(scan).copyWithLatestSchema().copy(clearScan);
        assertThat(read(latest))
                .extracting(r -> r.getInt(0), r -> r.getInt(2))
                .containsExactlyInAnyOrder(tuple(1, 7), tuple(2, 9));
    }

    @Test
    public void testTimeTravelBeforeDefaultAggregationWasAdded() throws Exception {
        writeTwoGroups("fields.tax.aggregate-function");
        alter(
                SchemaChange.removeOption("fields.tax.aggregate-function"),
                SchemaChange.setOption(CoreOptions.SEQUENCE_FIELD.key(), "tax"),
                SchemaChange.setOption(CoreOptions.FIELDS_DEFAULT_AGG_FUNC.key(), "sum"),
                SchemaChange.setOption("fields.amount.aggregate-function", "last_value"));
        alter(SchemaChange.renameColumn("amount", "total"));

        // Only tax inherits the new default. It can also be a sequence field because
        // its aggregation is not explicitly configured.
        FileStoreTable current = getTableDefault();
        FileStoreTable historical =
                current.copy(Collections.singletonMap(CoreOptions.SCAN_SNAPSHOT_ID.key(), "2"));
        for (FileStoreTable table : Arrays.asList(current, historical)) {
            assertThat(read(table))
                    .extracting(r -> r.getInt(2), r -> r.getInt(3))
                    .containsExactly(tuple(5, 10));
        }
        assertThatThrownBy(
                        () ->
                                historical
                                        .copy(
                                                Collections.singletonMap(
                                                        "fields.tax.aggregate-function", "max"))
                                        .store())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Should not define aggregation on sequence field: 'tax'");
    }

    private void writeTwoGroups(String sumOption) throws Exception {
        Schema schema =
                partialUpdateSchema()
                        .column("other_ts", DataTypes.INT())
                        .option("fields.other_ts.sequence-group", "tax")
                        .option(sumOption, "sum")
                        .build();
        catalog.createTable(identifier(), schema, false);
        FileStoreTable table = getTableDefault();
        write(table, GenericRow.of(1, 100, 7, 9, 100));
        write(table, GenericRow.of(1, 101, 5, 1, 101));
    }

    private void alter(SchemaChange... changes) throws Exception {
        catalog.alterTable(identifier(), Arrays.asList(changes), false);
    }

    private FileStoreTable atSnapshot(String id) throws Exception {
        return getTableDefault()
                .copy(Collections.singletonMap(CoreOptions.SCAN_SNAPSHOT_ID.key(), id));
    }

    private static FileStoreTable atVersion(FileStoreTable table, String version) {
        return table.copy(Collections.singletonMap(CoreOptions.SCAN_VERSION.key(), version));
    }

    private static Schema.Builder partialUpdateSchema() {
        return Schema.newBuilder()
                .column("id", DataTypes.INT())
                .column("ts", DataTypes.INT())
                .column("amount", DataTypes.INT())
                .column("tax", DataTypes.INT())
                .primaryKey("id")
                .option(CoreOptions.MERGE_ENGINE.key(), "partial-update")
                .option(CoreOptions.BUCKET.key(), "1")
                .option("fields.ts.sequence-group", "amount");
    }

    @Test
    public void testTimeTravelProjectionWithEvolvedAggregateFunction() throws Exception {
        // Time travel combines the historical column type with the current aggregation options,
        // so a projection that does not read the aggregated column must stay readable.
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("seq", DataTypes.BIGINT())
                        .column("label", DataTypes.VARCHAR(16))
                        .primaryKey("id")
                        .option(CoreOptions.MERGE_ENGINE.key(), "partial-update")
                        .option(CoreOptions.BUCKET.key(), "1")
                        .option("fields.seq.sequence-group", "label")
                        .build();
        catalog.createTable(identifier(), schema, false);
        write(getTableDefault(), GenericRow.of(1, 1L, BinaryString.fromString("a")));

        catalog.alterTable(
                identifier(), SchemaChange.updateColumnType("label", DataTypes.STRING()), false);
        catalog.alterTable(
                identifier(),
                SchemaChange.setOption("fields.label.aggregate-function", "listagg"),
                false);

        FileStoreTable historicalTable =
                getTableDefault()
                        .copy(Collections.singletonMap(CoreOptions.SCAN_SNAPSHOT_ID.key(), "1"));
        assertThat(historicalTable.schema().fields().get(2).type())
                .isEqualTo(DataTypes.VARCHAR(16));
        assertThat(read(historicalTable, new int[] {0}))
                .extracting(row -> row.getInt(0))
                .containsExactly(1);
    }

    private void assertHistoricalTable(FileStoreTable historicalTable, TableSchema historicalSchema)
            throws Exception {
        assertThat(historicalTable.schema().id()).isEqualTo(historicalSchema.id());
        assertThat(historicalTable.schema().fields()).isEqualTo(historicalSchema.fields());
        assertThat(read(historicalTable, new int[] {0}))
                .extracting(row -> row.getInt(0))
                .containsExactly(1);
    }

    private static Schema.Builder schemaBuilder(String directive, boolean withPayload) {
        Schema.Builder builder =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .option(CoreOptions.FILE_FORMAT.key(), "parquet")
                        .option(CoreOptions.FILE_COMPRESSION.key(), "none")
                        .option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true")
                        .option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true");
        if (withPayload) {
            builder.column("payload", sourceType(directive), directive);
        }
        if (directive.startsWith("__VECTOR")) {
            builder.option(CoreOptions.VECTOR_FILE_FORMAT.key(), "json");
        }
        return builder;
    }

    private static Stream<Arguments> columnDirectives() {
        return Stream.of(
                Arguments.of("__VECTOR_FIELD;3", CoreOptions.VECTOR_FIELD.key()),
                Arguments.of("__BLOB_FIELD", CoreOptions.BLOB_FIELD.key()),
                Arguments.of("__BLOB_DESCRIPTOR_FIELD", CoreOptions.BLOB_DESCRIPTOR_FIELD.key()),
                Arguments.of("__BLOB_VIEW_FIELD", CoreOptions.BLOB_VIEW_FIELD.key()));
    }

    private static DataType sourceType(String directive) {
        return directive.startsWith("__VECTOR")
                ? DataTypes.ARRAY(DataTypes.FLOAT())
                : DataTypes.BYTES();
    }
}
