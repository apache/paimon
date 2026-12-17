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

import org.apache.paimon.KeyValueFileStore;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.Decimal;
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericMap;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalArray;
import org.apache.paimon.data.InternalMap;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.data.serializer.InternalRowSerializer;
import org.apache.paimon.data.shredding.MapSelectedKeysMetadataUtils;
import org.apache.paimon.data.variant.GenericVariant;
import org.apache.paimon.data.variant.VariantMetadataUtils;
import org.apache.paimon.deletionvectors.BucketedDvMaintainer;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.fs.SeekableInputStreamWrapper;
import org.apache.paimon.io.CompactIncrement;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataFileMetaSerializer;
import org.apache.paimon.io.DataIncrement;
import org.apache.paimon.operation.MergeFileSplitRead;
import org.apache.paimon.options.Options;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.source.ChainSplit;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.IncrementalSplit;
import org.apache.paimon.table.source.InnerTableRead;
import org.apache.paimon.table.source.PostponeMergePlan;
import org.apache.paimon.table.source.PostponeMergeRead;
import org.apache.paimon.table.source.PostponeMergeReadBuilder;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.table.source.StreamTableScan;
import org.apache.paimon.table.source.splitread.IncrementalDiffSplitRead;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.MapType;
import org.apache.paimon.types.RowKind;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.InstantiationUtil;
import org.apache.paimon.utils.TraceableFileIO;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Nested read projections must not change the inputs to a field aggregate. */
class NestedAggregationReadTest extends TableTestBase {

    @ParameterizedTest
    @ValueSource(strings = {"collect", "nested_update", "nested_partial_update"})
    void testProjectArrayAfterMerge(String function) throws Exception {
        assertFullAndProjectedValues(createTable(function), 5, 5);
    }

    @ParameterizedTest
    @ValueSource(strings = {"collect", "nested_update", "nested_partial_update"})
    void testProjectArrayAfterIncrementalDiff(String function) throws Exception {
        assertFullAndProjectedValues(diffBetweenFirstTwoSnapshots(createTable(function)), 5);
    }

    @ParameterizedTest
    @CsvSource({
        "collect, 10", "collect, 20",
        "nested_update, 10", "nested_update, 20",
        "nested_partial_update, 10", "nested_partial_update, 20"
    })
    void testDiffComparesHiddenFields(String function, int payload) throws Exception {
        RowType element =
                DataTypes.ROW(
                        DataTypes.FIELD(0, "k", DataTypes.INT()),
                        DataTypes.FIELD(1, "payload", DataTypes.INT()),
                        DataTypes.FIELD(2, "v", DataTypes.INT()));
        Schema.Builder schema = aggregationSchema(element, function);
        if ("collect".equals(function)) {
            schema.option("fields.items.distinct", "false")
                    .option("fields.items.ignore-retract", "true");
        } else {
            schema.option("fields.items.nested-key", "k");
        }
        FileStoreTable table = createTable(schema.build());
        write(table, items(1, GenericRow.of(1, 10, 5)));
        // Overwrite so the scan cannot discard the before file as a shared file.
        overwriteRow(table, items(1, GenericRow.of(1, payload, 5)));

        FileStoreTable diff = diffBetweenFirstTwoSnapshots(table);
        RowType projection = itemsProjection(table, elementType(table).project("v"));
        ReadBuilder read = diff.newReadBuilder().withReadType(projection);
        List<Split> splits = read.newScan().plan().splits();
        assertThat(splits).hasSize(1);
        IncrementalSplit split = (IncrementalSplit) splits.get(0);
        assertThat(split.isStreaming()).isFalse();
        assertThat(split.beforeFiles()).hasSize(1);
        assertThat(split.afterFiles()).hasSize(1);
        assertThat(split.beforeFiles().get(0).fileName())
                .isNotEqualTo(split.afterFiles().get(0).fileName());

        Integer[] expected = payload == 10 ? new Integer[0] : new Integer[] {5};
        assertDiffRows(read.newRead().createReader(split), expected);
        MergeFileSplitRead merge =
                ((KeyValueFileStore) table.store()).newRead().withReadType(projection);
        RowType original = merge.actualReadType();
        IncrementalDiffSplitRead projected = new IncrementalDiffSplitRead(merge);
        assertDiffRows(projected.createReader(split), expected);
        projected.withReadType(projection);
        assertDiffRows(projected.createReader(split), expected);
        assertThat(merge.actualReadType()).isEqualTo(original);
    }

    private static void overwriteRow(FileStoreTable table, InternalRow row) throws Exception {
        BatchWriteBuilder builder = table.newBatchWriteBuilder().withOverwrite();
        try (BatchTableWrite write = builder.newWrite();
                BatchTableCommit commit = builder.newCommit()) {
            write.write(row);
            commit.commit(write.prepareCommit());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testOneSidedDiffPreservesMergeProjection(boolean subset) throws Exception {
        catalog.createTable(
                identifier(),
                aggregationSchema(payloadType(), "nested_update")
                        .option("fields.items.nested-key", "k")
                        .build(),
                false);
        FileStoreTable table = getTable(identifier());
        write(table, items(1, GenericRow.of(1, 5, new byte[0])));
        writePayload(table, new Random(42), 2, 2);

        CountingFileIO io = new CountingFileIO();
        FileStoreTable diff =
                diffBetweenFirstTwoSnapshots(FileStoreTableFactory.create(io, table.location()));
        RowType element = elementType(table).project("k", "v");
        RowType projection = itemsProjection(table, element);
        IncrementalSplit split =
                (IncrementalSplit) diff.newReadBuilder().newScan().plan().splits().get(0);
        assertThat(split.beforeFiles()).isEmpty();
        assertThat(split.afterFiles()).hasSize(1);
        RowType output = subset ? element.project("v") : element;
        try (RecordReader<InternalRow> reader =
                projectedDiff(diff, split, projection, itemsProjection(table, output))) {
            assertThat(readValues(reader, output)).hasSize(64).containsOnly(5);
        }
        assertThat(io.bytes).isBetween(1L, 32L * 1024);
    }

    @ParameterizedTest
    @ValueSource(strings = {"y", "reorder", "lenient"})
    void testOneSidedDiffWithDifferentVariantPaths(String projection) throws Exception {
        boolean reorder = projection.equals("reorder");
        boolean lenient = projection.equals("lenient");
        Schema.Builder schema =
                aggregationSchema(DataTypes.VARIANT(), "collect")
                        .column("payload", DataTypes.BYTES())
                        .option("fields.items.distinct", "false")
                        .option("fields.items.ignore-retract", "true");
        FileStoreTable table = createTable(schema.build());
        byte[] payload = new byte[128 * 1024];
        new Random(42).nextBytes(payload);
        GenericArray items =
                new GenericArray(new Object[] {GenericVariant.fromJson("{\"x\":3,\"y\":99}")});
        write(table, GenericRow.of(1, items, new byte[0]));
        write(table, GenericRow.of(2, items, payload));
        CountingFileIO io = new CountingFileIO();
        FileStoreTable diff =
                diffBetweenFirstTwoSnapshots(FileStoreTableFactory.create(io, table.location()));
        IncrementalSplit split =
                (IncrementalSplit) diff.newReadBuilder().newScan().plan().splits().get(0);
        assertThat(split.beforeFiles()).isEmpty();
        assertThat(split.afterFiles()).hasSize(1);

        // Each builder assigns ID 0 to its first path.
        VariantMetadataUtils.VariantRowTypeBuilder input =
                VariantMetadataUtils.VariantRowTypeBuilder.builder().field(DataTypes.INT(), "$.x");
        if (!lenient) {
            input.field(DataTypes.INT(), "$.y");
        }
        VariantMetadataUtils.VariantRowTypeBuilder output =
                VariantMetadataUtils.VariantRowTypeBuilder.builder()
                        .field(DataTypes.INT(), lenient ? "$.x" : "$.y", !lenient, "UTC");
        if (reorder) {
            output.field(DataTypes.INT(), "$.x");
        }
        List<Integer> values = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                projectedDiff(
                        diff,
                        split,
                        itemsProjection(table, input.build()),
                        itemsProjection(table, output.build()))) {
            reader.forEachRemaining(
                    row -> {
                        InternalRow item = row.getArray(0).getRow(0, reorder ? 2 : 1);
                        values.add(item.getInt(0));
                        if (reorder) {
                            values.add(item.getInt(1));
                        }
                    });
        }
        assertThat(values)
                .containsExactly(
                        reorder ? new Integer[] {99, 3} : new Integer[] {lenient ? 3 : 99});
        assertThat(io.bytes).isBetween(1L, 32L * 1024);
    }

    @Test
    void testOneSidedDiffWithNestedVariant() throws Exception {
        RowType element =
                DataTypes.ROW(
                        DataTypes.FIELD(0, "doc", DataTypes.VARIANT()),
                        DataTypes.FIELD(1, "payload", DataTypes.BYTES()));
        catalog.createTable(
                identifier(),
                aggregationSchema(element, "collect")
                        .option("fields.items.distinct", "false")
                        .option("fields.items.ignore-retract", "true")
                        .build(),
                false);
        FileStoreTable table = getTable(identifier());
        byte[] payload = new byte[128 * 1024];
        new Random(42).nextBytes(payload);
        GenericVariant doc = GenericVariant.fromJson("{\"x\":3,\"y\":99}");
        write(table, items(1, GenericRow.of(doc, new byte[0])));
        write(table, items(2, GenericRow.of(doc, payload)));
        CountingFileIO io = new CountingFileIO();
        FileStoreTable diff =
                diffBetweenFirstTwoSnapshots(FileStoreTableFactory.create(io, table.location()));
        IncrementalSplit split =
                (IncrementalSplit) diff.newReadBuilder().newScan().plan().splits().get(0);
        DataField field = elementType(table).getField("doc");
        RowType input =
                DataTypes.ROW(
                        field.newType(
                                VariantMetadataUtils.VariantRowTypeBuilder.builder()
                                        .field(DataTypes.INT(), "$.x")
                                        .build()));
        RowType output =
                DataTypes.ROW(
                        field.newType(
                                VariantMetadataUtils.VariantRowTypeBuilder.builder()
                                        .field(DataTypes.INT(), "$.y")
                                        .build()));
        List<Integer> values = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                projectedDiff(
                        diff,
                        split,
                        itemsProjection(table, input),
                        itemsProjection(table, output))) {
            reader.forEachRemaining(
                    row -> values.add(row.getArray(0).getRow(0, 1).getRow(0, 1).getInt(0)));
        }
        assertThat(values).containsExactly(99);
        assertThat(io.bytes).isBetween(1L, 32L * 1024);
    }

    @Test
    void testCollectRowWithSelectedKeysComment() throws Exception {
        DataField info =
                DataTypes.FIELD(0, "info", pair(), MapSelectedKeysMetadataUtils.METADATA_KEY + "v");
        FileStoreTable table = createCollectTable(DataTypes.ROW(info), true);
        write(table, items(1, GenericRow.of(GenericRow.of(1, 5))));
        write(table, items(1, GenericRow.of(GenericRow.of(2, 5))));

        DataField field = elementType(table).getField("info");
        RowType projected = DataTypes.ROW(field.newType(((RowType) field.type()).project("v")));
        List<Integer> values = new ArrayList<>();
        try (RecordReader<InternalRow> reader = readItems(table, projected)) {
            reader.forEachRemaining(
                    row -> {
                        InternalArray array = row.getArray(0);
                        for (int i = 0; i < array.size(); i++) {
                            values.add(array.getRow(i, 1).getRow(0, 1).getInt(0));
                        }
                    });
        }
        assertThat(values).containsExactly(5, 5);
    }

    @Test
    void testDiffWithArrayAndSelectedMapKeys() throws Exception {
        Schema schema =
                aggregationSchema(pair(), "collect")
                        .column(
                                "metrics",
                                DataTypes.MAP(DataTypes.STRING().notNull(), DataTypes.BIGINT()))
                        .option("fields.metrics.map.storage-layout", "shared-shredding")
                        .option("fields.metrics.aggregate-function", "last_value")
                        .build();
        FileStoreTable table = createTable(schema);
        Map<BinaryString, Long> metrics = new HashMap<>();
        metrics.put(BinaryString.fromString("visible"), 5L);
        metrics.put(BinaryString.fromString("hidden"), 10L);
        GenericArray items = new GenericArray(new Object[] {GenericRow.of(1, 7)});
        write(table, GenericRow.of(1, items, new GenericMap(metrics)));
        metrics.put(BinaryString.fromString("hidden"), 20L);
        overwriteRow(table, GenericRow.of(1, items, new GenericMap(metrics)));
        RowType keys =
                DataTypes.ROW(
                        DataTypes.FIELD(0, "0", DataTypes.BIGINT()),
                        DataTypes.FIELD(1, "1", DataTypes.BIGINT()));
        RowType projection =
                DataTypes.ROW(
                        MapSelectedKeysMetadataUtils.withSelectedKeys(
                                table.rowType().getField("metrics"),
                                keys,
                                Arrays.asList("missing", "visible")),
                        itemsProjection(table, elementType(table).project("v")).getField("items"));
        FileStoreTable diff = diffBetweenFirstTwoSnapshots(table);
        ReadBuilder read = diff.newReadBuilder().withReadType(projection);
        Split split = read.newScan().plan().splits().get(0);
        assertSelectedMapKeys(read.newRead().createReader(split));
        assertSelectedMapKeys(projectedDiff(diff, split, projection, projection));
    }

    private static void assertSelectedMapKeys(RecordReader<InternalRow> reader) throws Exception {
        List<Long> values = new ArrayList<>();
        try (RecordReader<InternalRow> rows = reader) {
            rows.forEachRemaining(
                    row -> {
                        InternalRow selected = row.getRow(0, 2);
                        assertThat(selected.isNullAt(0)).isTrue();
                        values.add(selected.getLong(1));
                        assertThat(row.getArray(1).getRow(0, 1).getInt(0)).isEqualTo(7);
                    });
        }
        assertThat(values).containsExactly(5L);
    }

    private static RecordReader<InternalRow> projectedDiff(
            FileStoreTable table, Split split, RowType input, RowType output) throws Exception {
        MergeFileSplitRead merge =
                ((KeyValueFileStore) table.store()).newRead().withReadType(input);
        return new IncrementalDiffSplitRead(merge).withReadType(output).createReader(split);
    }

    private static void assertDiffRows(RecordReader<InternalRow> reader, Integer[] expected)
            throws Exception {
        List<Integer> values = new ArrayList<>();
        try (RecordReader<InternalRow> rows = reader) {
            rows.forEachRemaining(
                    row -> {
                        assertThat(row.getFieldCount()).isOne();
                        InternalArray items = row.getArray(0);
                        assertThat(items.size()).isOne();
                        values.add(items.getRow(0, 1).getInt(0));
                    });
        }
        assertThat(values).containsExactly(expected);
    }

    @Test
    void testDiffWithRenamedArrayField() throws Exception {
        FileStoreTable table = createCollectTable(pair(), false);
        write(table, items(1, GenericRow.of(1, 10)));
        RowType previous = elementType(table);
        catalog.alterTable(
                identifier(),
                SchemaChange.renameColumn(new String[] {"items", "element", "v"}, "val"),
                false);
        FileStoreTable current = getTable(identifier());
        write(current, items(1, GenericRow.of(2, 20)));

        FileStoreTable diff = diffBetweenFirstTwoSnapshots(current);
        assertThat(readValues(diff, previous)).containsExactly(20);
        assertThat(readValues(diff, previous.project("v"))).containsExactly(20);
        assertThat(readValues(diff, elementType(current).project("val"))).containsExactly(20);

        // A merge reader can also carry the old name while DIFF requests the current one.
        Split split = diff.newReadBuilder().newScan().plan().splits().get(0);
        for (RowType input : Arrays.asList(previous, previous.project("v"))) {
            RowType output =
                    input.getFieldCount() == 1
                            ? elementType(current).project("val")
                            : elementType(current);
            try (RecordReader<InternalRow> reader =
                    projectedDiff(
                            current,
                            split,
                            itemsProjection(current, input),
                            itemsProjection(current, output))) {
                assertThat(readValues(reader, output, output.getFieldIndex("val")))
                        .containsExactly(20);
            }
        }

        RowType invalid = DataTypes.ROW(previous.getField("v").newName("invalid"));
        assertThatThrownBy(() -> readValues(diff, invalid))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Field name mismatch");
    }

    private static FileStoreTable diffBetweenFirstTwoSnapshots(FileStoreTable table) {
        Map<String, String> options = new HashMap<>();
        options.put("incremental-between", "1,2");
        options.put("incremental-between-scan-mode", "diff");
        return table.copy(options);
    }

    @Test
    void testDiffWithAddedChild() throws Exception {
        FileStoreTable table = createCollectTable(pair(), true);
        write(table, items(1, GenericRow.of(1, 10)));
        write(table, items(1, GenericRow.of(2, 20)));
        RowType requested = elementType(addElementField("extra")).project("extra");
        FileStoreTable diff = diffBetweenFirstTwoSnapshots(table);
        assertThat(readValues(diff, elementType(table))).containsExactly(20);
        List<Boolean> nulls = new ArrayList<>();
        try (RecordReader<InternalRow> reader = readItems(diff, requested)) {
            reader.forEachRemaining(
                    row -> {
                        InternalArray items = row.getArray(0);
                        for (int i = 0; i < items.size(); i++) {
                            nulls.add(items.getRow(i, 1).isNullAt(0));
                        }
                    });
        }
        assertThat(nulls).containsExactly(true);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testEmptyElementProjection(boolean distinct) throws Exception {
        FileStoreTable table = createCollectTable(pair(), distinct);
        write(table, items(1, GenericRow.of(1, 10)));
        write(table, items(1, GenericRow.of(2, 20)));
        if (distinct) {
            write(table, items(2, GenericRow.of(3, 30)));
        }
        RowType empty = elementType(table).copy(Collections.emptyList());
        InternalRowSerializer serializer = new InternalRowSerializer(itemsProjection(table, empty));
        List<Integer> arities = new ArrayList<>();
        try (RecordReader<InternalRow> reader = readItems(table, empty)) {
            reader.forEachRemaining(
                    row -> {
                        InternalArray array = row.getArray(0);
                        for (int i = 0; i < array.size(); i++) {
                            arities.add(array.getRow(i, 0).getFieldCount());
                        }
                        serializer.copy(row);
                    });
        }
        assertThat(arities).hasSize(distinct ? 3 : 2).containsOnly(0);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testEmptyMapKeyProjection(boolean distinct) throws Exception {
        FileStoreTable table = createCollectTable(DataTypes.MAP(pair(), DataTypes.INT()), distinct);
        write(table, items(1, new GenericMap(Collections.singletonMap(GenericRow.of(1, 2), 10))));
        write(table, items(1, new GenericMap(Collections.singletonMap(GenericRow.of(3, 4), 20))));

        ArrayType items = (ArrayType) table.rowType().getField("items").type();
        MapType map = (MapType) items.getElementType();
        RowType key = (RowType) map.getKeyType();
        DataType requested =
                map.newKeyValueType(key.copy(Collections.emptyList()), map.getValueType());
        InternalRowSerializer serializer =
                new InternalRowSerializer(itemsProjection(table, requested));
        List<Integer> values = new ArrayList<>();
        try (RecordReader<InternalRow> reader = readItems(table, requested)) {
            reader.forEachRemaining(
                    row -> {
                        InternalArray array = serializer.copy(row).getArray(0);
                        for (int i = 0; i < array.size(); i++) {
                            InternalMap entry = array.getMap(i);
                            assertThat(entry.keyArray().getRow(0, 0).getFieldCount()).isZero();
                            values.add(entry.valueArray().getInt(0));
                        }
                    });
        }
        assertThat(values).containsExactly(10, 20);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testCollectAcrossSchemas(boolean distinct) throws Exception {
        write(
                createCollectTable(pair(), distinct),
                items(1, GenericRow.of(1, 10), GenericRow.of(2, 20)));
        FileStoreTable table = addElementField("extra");
        write(table, items(1, GenericRow.of(3, 30, 300)));
        assertFullAndProjectedValues(table, 10, 20, 30);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testCollectHistoricalSnapshotWithNewElementField(boolean distinct) throws Exception {
        FileStoreTable table = createCollectTable(pair(), distinct);
        write(table, items(1, GenericRow.of(1, 10), GenericRow.of(2, 20), GenericRow.of(3, 10)));
        // Both distinct and retract need k to distinguish the two elements with v = 10.
        GenericRow second = items(1, GenericRow.of(3, 10));
        if (!distinct) {
            second.setRowKind(RowKind.UPDATE_BEFORE);
        }
        write(table, second);
        long snapshotId = table.snapshotManager().latestSnapshotId();
        FileStoreTable current = addElementField("extra");
        write(current, items(1, GenericRow.of(4, 40, 400)));

        FileStoreTable historical = atSnapshot(current, snapshotId);
        RowType requested = elementType(current).project("v", "extra");
        ReadBuilder builder =
                historical.newReadBuilder().withReadType(itemsProjection(current, requested));
        List<Integer> values = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                builder.newRead().createReader(builder.newScan().plan())) {
            reader.forEachRemaining(
                    row -> {
                        InternalArray array = row.getArray(0);
                        for (int i = 0; i < array.size(); i++) {
                            InternalRow item = array.getRow(i, requested.getFieldCount());
                            values.add(item.getInt(0));
                            assertThat(item.isNullAt(1)).isTrue();
                        }
                    });
        }
        assertThat(values)
                .containsExactly(distinct ? new Integer[] {10, 20, 10} : new Integer[] {10, 20});
    }

    @ParameterizedTest
    @CsvSource({
        "nested_update, false, spare",
        "nested_partial_update, false, spare",
        "nested_update, true, spare",
        "nested_update, false, fresh",
        "nested_partial_update, false, fresh",
        "nested_update, true, fresh"
    })
    void testProjectedRenamedDependency(String function, boolean sequence, String renamed)
            throws Exception {
        RowType element =
                DataTypes.ROW(
                        DataTypes.FIELD(0, "k", DataTypes.INT()),
                        DataTypes.FIELD(1, "v", DataTypes.INT()),
                        DataTypes.FIELD(2, "s", DataTypes.INT()),
                        DataTypes.FIELD(3, "spare", DataTypes.INT()));
        String option = sequence ? "fields.items.nested-sequence-field" : "fields.items.nested-key";
        String name = sequence ? "s" : "k";
        Schema.Builder schema =
                aggregationSchema(element, function).option("fields.items.nested-key", "k");
        catalog.createTable(identifier(), schema.option(option, name).build(), false);
        FileStoreTable table = getTable(identifier());
        write(table, items(1, GenericRow.of(1, 10, 2, 7)));
        // Replace the first file so a real DIFF plan retains both sides.
        overwriteRow(table, items(1, GenericRow.of(1, 10, 2, 7)));
        write(table, items(1, GenericRow.of(sequence ? 1 : 2, 20, 1, 7)));

        catalog.alterTable(
                identifier(),
                Arrays.asList(
                        SchemaChange.dropColumn(new String[] {"items", "element", "spare"}),
                        SchemaChange.renameColumn(new String[] {"items", "element", name}, renamed),
                        SchemaChange.setOption(option, renamed)),
                false);
        FileStoreTable current = getTable(identifier());
        FileStoreTable historical = atSnapshot(current, 3);
        RowType both = elementType(current).project("v", renamed);
        RowType onlyValue = both.project("v");
        Integer[] expected = sequence ? new Integer[] {10} : new Integer[] {10, 20};
        assertThat(readValues(historical, both)).containsExactlyInAnyOrder(expected);
        assertThat(readValues(historical, onlyValue)).containsExactlyInAnyOrder(expected);
        assertThat(readValues(historical, elementType(historical)))
                .containsExactlyInAnyOrder(expected);

        // Rebuilding a table from a schema with runtime options must survive serialization.
        Map<String, String> copied =
                new HashMap<>(current.schemaManager().latest().get().options());
        FileStoreTable decorated = current.copy(Collections.singletonMap("read.batch-size", "128"));
        FileStoreTable rebuilt =
                FileStoreTableFactory.create(
                        current.fileIO(), current.location(), decorated.schema());
        for (FileStoreTable source :
                Arrays.asList(current, rebuilt, InstantiationUtil.clone(rebuilt))) {
            assertThat(readValues(atSnapshot(source.copy(copied), 3), onlyValue))
                    .containsExactlyInAnyOrder(expected);
        }
        copied.put("scan.snapshot-id", "3");
        FileStoreTable viaCopy = current.copy(copied);
        assertThat(readValues(viaCopy, onlyValue)).containsExactlyInAnyOrder(expected);
        assertThat(historical.copyWithLatestSchema().options()).containsEntry(option, renamed);

        // An explicit override can still select the original spare column in the snapshot.
        FileStoreTable explicit = viaCopy.copy(Collections.singletonMap(option, "spare"));
        assertThat(readValues(explicit, onlyValue)).containsExactly(20);
        assertThat(readValues(explicit.copy(Collections.emptyMap()), onlyValue))
                .containsExactly(20);

        FileStoreTable repeated = explicit.copy(explicit.options());
        assertThat(readValues(repeated, onlyValue)).containsExactly(20);
        assertThat(readValues(atSnapshot(repeated, 3), onlyValue)).containsExactly(20);

        // Repeating the same dependency keeps its binding, regardless of other options.
        Map<String, String> partial = new HashMap<>();
        partial.put("merge-engine", "aggregation");
        partial.put(option, renamed);
        FileStoreTable configured = current.copy(current.options()).copy(partial);
        assertThat(readValues(atSnapshot(configured, 3), onlyValue))
                .containsExactlyInAnyOrder(expected);

        Map<String, String> options = new HashMap<>();
        options.put("scan.snapshot-id", null);
        options.put("scan.mode", null);
        options.put("incremental-between", "1,3");
        options.put("incremental-between-scan-mode", "diff");
        FileStoreTable diff = historical.copy(options);
        IncrementalSplit split =
                (IncrementalSplit) diff.newReadBuilder().newScan().plan().splits().get(0);
        assertThat(split.beforeFiles()).hasSize(1);
        assertThat(split.afterFiles()).hasSize(2);
        // A lower sequence leaves the complete record unchanged.
        Integer[] changes = sequence ? new Integer[0] : expected;
        for (RowType requested : Arrays.asList(both, onlyValue)) {
            assertThat(readValues(diff, requested)).containsExactlyInAnyOrder(changes);
            RowType projection = itemsProjection(diff, requested);
            try (RecordReader<InternalRow> reader =
                    projectedDiff(diff, split, projection, projection)) {
                assertThat(readValues(reader, requested)).containsExactlyInAnyOrder(changes);
            }
        }
    }

    @Test
    void testCopiedNestedKeyAcrossSnapshots() throws Exception {
        String key = "fields.items.nested-key";
        RowType element =
                DataTypes.ROW(
                        DataTypes.FIELD(0, "k", DataTypes.INT()),
                        DataTypes.FIELD(1, "v", DataTypes.INT()),
                        DataTypes.FIELD(2, "s", DataTypes.INT()),
                        DataTypes.FIELD(3, "spare", DataTypes.INT()));
        catalog.createTable(
                identifier(),
                aggregationSchema(element, "nested_update").option(key, "k").build(),
                false);
        FileStoreTable original = getTable(identifier());
        write(original, items(1, GenericRow.of(1, 10, 2, 7)));
        write(original, items(1, GenericRow.of(2, 20, 1, 7)));
        catalog.alterTable(
                identifier(),
                Arrays.asList(
                        SchemaChange.dropColumn(new String[] {"items", "element", "spare"}),
                        SchemaChange.renameColumn(new String[] {"items", "element", "k"}, "middle"),
                        SchemaChange.setOption(key, "middle")),
                false);
        FileStoreTable middle = getTable(identifier());
        write(middle, items(2, GenericRow.of(3, 30, 3)));
        catalog.alterTable(
                identifier(),
                Arrays.asList(
                        SchemaChange.renameColumn(
                                new String[] {"items", "element", "middle"}, "spare"),
                        SchemaChange.setOption(key, "spare")),
                false);

        FileStoreTable current = getTable(identifier());
        RowType onlyValue = elementType(current).project("v");
        Map<String, String> copied =
                new HashMap<>(current.schemaManager().latest().get().options());
        FileStoreTable configured = current.copy(copied);
        copied.put("scan.snapshot-id", "2");
        // A saved table's own options still refer to its schema after another rename.
        Map<String, String> saved = new HashMap<>(middle.options());
        saved.put("scan.snapshot-id", "2");
        assertThat(readValues(middle.copy(saved), onlyValue)).containsExactlyInAnyOrder(10, 20);
        FileStoreTable previous = atSnapshot(current, 3);
        assertThat(readValues(atSnapshot(previous, 2), onlyValue))
                .containsExactlyInAnyOrder(10, 20);
        // Changing middle to spare explicitly selects the old spare field in snapshot 2.
        assertThat(readValues(previous.copy(copied), onlyValue)).containsExactly(20);
        catalog.alterTable(
                identifier(),
                Collections.singletonList(SchemaChange.setOption("read.batch-size", "128")),
                false);
        assertThat(readValues(previous.copy(copied), onlyValue)).containsExactly(20);
        // An explicit sequence override does not change an inherited key.
        Map<String, String> overrides = new HashMap<>();
        overrides.put("scan.snapshot-id", "2");
        overrides.put("fields.items.nested-sequence-field", "s");
        assertThat(readValues(configured.copy(overrides), onlyValue))
                .containsExactlyInAnyOrder(10, 20);
    }

    @Test
    void testCopyNestedOptionsDoesNotReadSchema() throws Exception {
        catalog.createTable(
                identifier(),
                aggregationSchema(pair(), "nested_update")
                        .option("fields.items.nested-key", "k")
                        .build(),
                false);
        FileStoreTable table = getTable(identifier());
        Map<String, String> persisted = table.schemaManager().latest().get().options();
        CountingFileIO io = new CountingFileIO();
        FileStoreTable current = FileStoreTableFactory.create(io, table.location());
        io.schemaOpens = 0;
        FileStoreTable configured =
                current.copy(Collections.singletonMap("read.batch-size", "128"));
        assertThat(io.schemaOpens).isZero();
        for (FileStoreTable source :
                Arrays.asList(configured, InstantiationUtil.clone(configured))) {
            source.copy(persisted).copy(persisted);
            assertThat(((CountingFileIO) source.fileIO()).schemaOpens).isZero();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testOpenBranchWithNestedOptions(boolean full) throws Exception {
        String key = "fields.items.nested-key";
        catalog.createTable(
                identifier(),
                aggregationSchema(pair(), "nested_update").option(key, "k").build(),
                false);
        FileStoreTable main = getTable(identifier());
        main.createBranch("dev");
        Identifier dev =
                new Identifier(identifier().getDatabaseName(), identifier().getTableName(), "dev");
        catalog.alterTable(
                dev,
                Arrays.asList(
                        SchemaChange.renameColumn(new String[] {"items", "element", "k"}, "key2"),
                        SchemaChange.setOption(key, "key2")),
                false);
        FileStoreTable branch = getTable(dev);
        assertThat(branch.schema().id()).isGreaterThan(main.schema().id());
        write(branch, items(1, GenericRow.of(1, 10)));
        write(branch, items(1, GenericRow.of(2, 20)));

        Options options = full ? Options.fromMap(branch.options()) : new Options();
        options.set("path", main.location().toString());
        options.set("branch", "dev");
        options.set("merge-engine", "aggregation");
        options.set(key, "key2");
        CountingFileIO io = new CountingFileIO();
        FileStoreTable opened = FileStoreTableFactory.create(io, options);
        assertThat(io.schemaOpens).isOne();
        assertThat(readValues(opened, elementType(branch).project("v")))
                .containsExactlyInAnyOrder(10, 20);
    }

    @Test
    void testStreamingSplitWithRenamedNestedKey() throws Exception {
        String key = "fields.items.nested-key";
        catalog.createTable(
                identifier(),
                aggregationSchema(pair(), "nested_update").option(key, "k").build(),
                false);
        FileStoreTable table = getTable(identifier());
        write(table, items(1, GenericRow.of(1, 10)));
        StreamTableScan scan = table.newReadBuilder().newStreamScan();
        scan.plan();
        write(table, items(1, GenericRow.of(2, 20)));
        DataSplit delta = (DataSplit) scan.plan().splits().get(0);
        assertThat(delta.isStreaming()).isTrue();

        catalog.alterTable(
                identifier(),
                Arrays.asList(
                        SchemaChange.renameColumn(new String[] {"items", "element", "k"}, "key2"),
                        SchemaChange.setOption(key, "key2")),
                false);
        FileStoreTable historical = atSnapshot(getTable(identifier()), 2);
        assertThat(readValues(historical, delta, elementType(table).project("v")))
                .containsExactly(20);
    }

    @Test
    void testChainedRenamesOfProjectedKey() throws Exception {
        RowType element =
                DataTypes.ROW(
                        DataTypes.FIELD(0, "k", DataTypes.INT()),
                        DataTypes.FIELD(1, "v", DataTypes.INT()),
                        DataTypes.FIELD(2, "a", DataTypes.INT()),
                        DataTypes.FIELD(3, "b", DataTypes.INT()));
        String key = "fields.items.nested-key";
        catalog.createTable(
                identifier(),
                aggregationSchema(element, "nested_update").option(key, "k").build(),
                false);
        FileStoreTable table = getTable(identifier());
        write(table, items(1, GenericRow.of(1, 10, 7, 8)));
        write(table, items(1, GenericRow.of(2, 20, 7, 8)));
        catalog.alterTable(
                identifier(),
                Arrays.asList(
                        SchemaChange.renameColumn(new String[] {"items", "element", "b"}, "c"),
                        SchemaChange.renameColumn(new String[] {"items", "element", "a"}, "b"),
                        SchemaChange.renameColumn(new String[] {"items", "element", "k"}, "a"),
                        SchemaChange.setOption(key, "a")),
                false);
        FileStoreTable current = getTable(identifier());
        FileStoreTable historical = atSnapshot(current, 2);
        assertThat(readValues(historical, elementType(current))).containsExactlyInAnyOrder(10, 20);
    }

    @ParameterizedTest
    @CsvSource({"nested_update, false", "nested_partial_update, false", "nested_update, true"})
    void testHistoricalRecreatedDependency(String function, boolean sequence) throws Exception {
        RowType element =
                DataTypes.ROW(
                        DataTypes.FIELD(0, "k", DataTypes.INT()),
                        DataTypes.FIELD(1, "v", DataTypes.INT()),
                        DataTypes.FIELD(2, "value", DataTypes.INT()));
        Schema.Builder schema =
                aggregationSchema(element, function)
                        .option("fields.items.nested-key", sequence ? "k" : "v");
        if (sequence) {
            schema.option("fields.items.nested-sequence-field", "v");
        }
        FileStoreTable table = createTable(schema.build());
        // The two old v values must either distinguish the keys or select the first row.
        write(table, items(1, GenericRow.of(1, 20, 100)));
        write(table, items(1, GenericRow.of(1, 10, 200)));
        long snapshotId = table.snapshotManager().latestSnapshotId();
        String[] path = {"items", "element", "v"};
        catalog.alterTable(
                identifier(),
                Arrays.asList(
                        SchemaChange.dropColumn(path),
                        SchemaChange.addColumn(path, DataTypes.INT(), null, null)),
                false);
        FileStoreTable current = getTable(identifier());
        write(current, items(1, GenericRow.of(1, 300, 30)));
        FileStoreTable historical = atSnapshot(current, snapshotId);
        RowType requested = elementType(current).project("value", "v");
        assertThat(requested.getField("v").id())
                .isNotEqualTo(elementType(table).getField("v").id());
        assertThat(readWithRecreatedField(historical, requested))
                .containsExactlyInAnyOrder(
                        sequence ? new Integer[] {100} : new Integer[] {100, 200});
    }

    @Test
    void testReadHistoricalSchemaOnceForMultipleRenames() throws Exception {
        RowType original = elementType(createCollectTable(pair(), true));
        catalog.alterTable(
                identifier(),
                Arrays.asList(
                        SchemaChange.renameColumn(new String[] {"items", "element", "k"}, "key"),
                        SchemaChange.renameColumn(new String[] {"items", "element", "v"}, "val")),
                false);
        FileStoreTable current = getTable(identifier());
        write(current, items(1, GenericRow.of(1, 10)));
        write(current, items(1, GenericRow.of(2, 20)));

        CountingFileIO io = new CountingFileIO();
        FileStoreTable table = FileStoreTableFactory.create(io, current.location());
        DataSplit split = singleSplit(table);
        io.schemaOpens = 0;
        assertThat(readValues(table, split, elementType(table).project("val")))
                .containsExactly(10, 20);
        assertThat(io.schemaOpens).isZero();
        assertThat(readValues(table, split, original)).containsExactly(10, 20);
        assertThat(io.schemaOpens).isOne();
    }

    @Test
    void testReuseReadAcrossRenames() throws Exception {
        FileStoreTable table = createCollectTable(pair(), true);
        write(table, items(1, GenericRow.of(1, 10)));
        write(table, items(1, GenericRow.of(2, 20)));
        DataSplit split = singleSplit(table);
        InnerTableRead read = table.newRead();
        String previous = "v";
        for (String name : Arrays.asList("val", "amount")) {
            catalog.alterTable(
                    identifier(),
                    SchemaChange.renameColumn(new String[] {"items", "element", previous}, name),
                    false);
            RowType element = elementType(getTable(identifier())).project(name);
            try (RecordReader<InternalRow> reader =
                    read.withReadType(itemsProjection(table, element)).createReader(split)) {
                assertThat(readValues(reader, element)).containsExactly(10, 20);
            }
            previous = name;
        }
    }

    @Test
    void testRenamedElementWithDistinctCollect() throws Exception {
        FileStoreTable table = createCollectTable(pair(), true);
        write(table, items(1, GenericRow.of(1, 10)));
        write(table, items(1, GenericRow.of(2, 20)));
        RowType previous = elementType(table).project("v");
        long snapshotId = table.snapshotManager().latestSnapshotId();
        catalog.alterTable(
                identifier(),
                SchemaChange.renameColumn(new String[] {"items", "element", "v"}, "new_v"),
                false);
        FileStoreTable current = getTable(identifier());
        write(current, items(1, GenericRow.of(3, 30)));

        FileStoreTable historical = atSnapshot(current, snapshotId);
        assertThat(readValues(historical, elementType(current).project("new_v")))
                .containsExactly(10, 20);

        // The same latest snapshot must accept the previous name with or without time travel.
        long latest = current.snapshotManager().latestSnapshotId();
        FileStoreTable pinned = atSnapshot(current, latest);
        assertThat(singleSplit(current).snapshotId()).isEqualTo(latest);
        assertThat(singleSplit(pinned).snapshotId()).isEqualTo(latest);
        assertThat(readValues(current, previous)).containsExactly(10, 20, 30);
        assertThat(readValues(pinned, previous)).containsExactly(10, 20, 30);

        // A real name from a different field ID is still invalid.
        RowType invalid = DataTypes.ROW(previous.getField("v").newName("k"));
        assertThatThrownBy(() -> readValues(pinned, invalid))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Field name mismatch");
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testHistoricalRecreatedElementField(boolean distinct) throws Exception {
        FileStoreTable table = createCollectTable(pair(), distinct);
        // Only the old v distinguishes the two elements during distinct aggregation.
        write(table, items(1, GenericRow.of(1, 10)));
        write(table, items(1, GenericRow.of(1, 20)));
        long snapshotId = table.snapshotManager().latestSnapshotId();
        String[] path = {"items", "element", "v"};
        catalog.alterTable(identifier(), SchemaChange.dropColumn(path), false);
        catalog.alterTable(
                identifier(), SchemaChange.addColumn(path, DataTypes.INT(), null, null), false);
        FileStoreTable current = getTable(identifier());
        write(current, items(1, GenericRow.of(3, 30)));

        FileStoreTable historical = atSnapshot(current, snapshotId);
        assertThat(readWithRecreatedField(historical, elementType(current))).containsExactly(1, 1);
    }

    private static List<Integer> readWithRecreatedField(
            FileStoreTable historical, RowType requested) throws Exception {
        List<Integer> values = new ArrayList<>();
        try (RecordReader<InternalRow> reader = readItems(historical, requested)) {
            reader.forEachRemaining(
                    row -> {
                        InternalArray array = row.getArray(0);
                        for (int i = 0; i < array.size(); i++) {
                            InternalRow item = array.getRow(i, 2);
                            values.add(item.getInt(0));
                            assertThat(item.isNullAt(1)).isTrue();
                        }
                    });
        }
        return values;
    }

    @ParameterizedTest
    @CsvSource({"false, false", "false, true", "true, false", "true, true"})
    void testCollectMapsAcrossSchemas(boolean distinct, boolean project) throws Exception {
        write(
                createCollectTable(DataTypes.MAP(DataTypes.INT(), pair()), distinct),
                items(1, mapItem(1, GenericRow.of(1, 10)), mapItem(2, GenericRow.of(2, 20))));
        catalog.alterTable(
                identifier(),
                SchemaChange.addColumn(
                        new String[] {"items", "element", "value", "extra"},
                        DataTypes.INT(),
                        null,
                        null),
                false);
        FileStoreTable table = getTable(identifier());
        write(table, items(1, mapItem(3, GenericRow.of(3, 30, 300))));

        DataField items = table.rowType().getField("items");
        MapType map = (MapType) ((ArrayType) items.type()).getElementType();
        RowType value = (RowType) map.getValueType();
        RowType requested = project ? value.project("v") : value;
        DataType element = map.newKeyValueType(map.getKeyType(), requested);

        List<Integer> keys = new ArrayList<>();
        List<Integer> values = new ArrayList<>();
        try (RecordReader<InternalRow> reader = readItems(table, element)) {
            reader.forEachRemaining(
                    row -> {
                        InternalArray array = row.getArray(0);
                        for (int i = 0; i < array.size(); i++) {
                            InternalMap entry = array.getMap(i);
                            keys.add(entry.keyArray().getInt(0));
                            InternalRow item =
                                    entry.valueArray().getRow(0, requested.getFieldCount());
                            values.add(item.getInt(requested.getFieldIndex("v")));
                        }
                    });
        }
        assertThat(values).containsExactly(10, 20, 30);
        assertThat(keys).containsExactly(1, 2, 3);
    }

    private static GenericMap mapItem(int key, GenericRow value) {
        return new GenericMap(Collections.singletonMap(key, value));
    }

    @ParameterizedTest
    @CsvSource({
        "collect, true, UPDATE_BEFORE",
        "nested_update, true, UPDATE_BEFORE",
        "collect, false, UPDATE_BEFORE",
        "collect, false, DELETE",
        "nested_update, false, UPDATE_BEFORE"
    })
    void testRetractProjectedElement(String function, boolean removeOnDelete, RowKind kind)
            throws Exception {
        Schema schema =
                aggregationSchema(pair(), function)
                        .option(
                                "aggregation.remove-record-on-delete",
                                Boolean.toString(removeOnDelete))
                        .build();
        FileStoreTable table = createTable(schema);
        write(table, items(1, GenericRow.of(1, 10), GenericRow.of(2, 20), GenericRow.of(3, 10)));
        // The two 10s are distinguishable only by the unprojected field k.
        GenericRow before = items(1, GenericRow.of(3, 10));
        before.setRowKind(kind);
        write(table, before);
        write(table, items(1, GenericRow.of(3, 30)));
        assertFullAndProjectedValues(table, 10, 20, 30);
    }

    @ParameterizedTest
    @ValueSource(strings = {"collect", "nested_update"})
    void testUnknownRetractCount(String function) throws Exception {
        catalog.createTable(identifier(), aggregationSchema(pair(), function).build(), false);
        FileStoreTable table = getTable(identifier());
        write(table, items(1, GenericRow.of(1, 5), GenericRow.of(2, 9), GenericRow.of(3, 5)));
        GenericRow before = items(1, GenericRow.of(3, 5));
        before.setRowKind(RowKind.UPDATE_BEFORE);
        write(table, before);
        DataSplit split = singleSplit(table);

        RowType projected = elementType(table).project("v");
        FileStoreTable chain = asChainTable(table);
        assertThat(readValues(chain, ChainSplit.from(split, "main"), projected))
                .containsExactly(5, 9);

        // Simulate a legacy file whose metadata does not record UPDATE_BEFORE counts.
        split.dataFiles()
                .replaceAll(
                        file ->
                                file.deleteRowCount().orElse(0L) == 0L
                                        ? file
                                        : withoutDeleteRowCount(file));
        assertThat(split.dataFiles()).anyMatch(file -> !file.deleteRowCount().isPresent());

        assertThat(readValues(table, split, projected)).containsExactly(5, 9);
        assertThat(readValues(chain, ChainSplit.from(split, "main"), projected))
                .containsExactly(5, 9);
    }

    private static DataFileMeta withoutDeleteRowCount(DataFileMeta file) {
        DataFileMetaSerializer serializer = new DataFileMetaSerializer();
        GenericRow row = (GenericRow) serializer.toRow(file);
        row.setField(DataFileMeta.SCHEMA.getFieldIndex(DataFileMeta.DELETE_ROW_COUNT), null);
        return serializer.fromRow(row);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testCollectWithElementCast(boolean evolve) throws Exception {
        FileStoreTable table = createCollectTable(DataTypes.INT(), false);
        write(table, items(1, 1, 2));
        if (evolve) {
            catalog.alterTable(
                    identifier(), SchemaChange.addColumn("extra", DataTypes.INT()), false);
            table = getTable(identifier());
        }
        write(
                table,
                evolve ? GenericRow.of(1, new GenericArray(new Object[] {3}), 99) : items(1, 3));

        List<Long> values = new ArrayList<>();
        try (RecordReader<InternalRow> reader = readItems(table, DataTypes.BIGINT())) {
            reader.forEachRemaining(
                    row -> {
                        InternalArray array = row.getArray(0);
                        for (int i = 0; i < array.size(); i++) {
                            values.add(array.getLong(i));
                        }
                    });
        }
        assertThat(values).containsExactly(1L, 2L, 3L);
    }

    @ParameterizedTest
    @CsvSource({"false, true", "true, true", "true, false"})
    void testDiffWithProjectedMergeReader(boolean hasBefore, boolean projectDiff) throws Exception {
        FileStoreTable table = createCollectTable(pair(), false);
        write(table, items(1, GenericRow.of(1, 10)));
        DataSplit first = singleSplit(table);
        if (hasBefore) {
            write(table, items(1, GenericRow.of(2, 20)));
        }
        DataSplit last = singleSplit(table);
        IncrementalSplit split =
                new IncrementalSplit(
                        last.snapshotId(),
                        last.partition(),
                        last.bucket(),
                        1,
                        hasBefore ? first.dataFiles() : Collections.emptyList(),
                        null,
                        last.dataFiles(),
                        null,
                        false);
        RowType element = elementType(table).project("v");
        RowType projection = itemsProjection(table, element);
        MergeFileSplitRead merge =
                ((KeyValueFileStore) table.store()).newRead().withReadType(projection);
        IncrementalDiffSplitRead diff = new IncrementalDiffSplitRead(merge);
        if (projectDiff) {
            diff.withReadType(projection);
        }
        try (RecordReader<InternalRow> reader = diff.createReader(split)) {
            assertThat(readValues(reader, element))
                    .containsExactly(hasBefore ? new Integer[] {10, 20} : new Integer[] {10});
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testRetainReaderProjection(boolean executeFilter) throws Exception {
        FileStoreTable table = createCollectTable(pair(), true);
        write(table, items(1, GenericRow.of(1, 10)));
        write(table, items(1, GenericRow.of(2, 20)));
        write(table, items(2, GenericRow.of(3, 30)));
        DataSplit split = singleSplit(table);
        RowType full = elementType(table);
        RowType projected = full.project("v");
        InnerTableRead read = table.newRead().withReadType(itemsProjection(table, projected));
        if (executeFilter) {
            read.withFilter(new PredicateBuilder(table.rowType()).isNotNull(1));
        }
        // The first reader opens its sections only after the shared read has been reconfigured.
        try (RecordReader<InternalRow> first = read.createReader(split);
                RecordReader<InternalRow> second =
                        executeFilter
                                ? read.executeFilter().createReader(split)
                                : read.withReadType(itemsProjection(table, full))
                                        .createReader(split)) {
            assertThat(readValues(second, executeFilter ? projected : full))
                    .containsExactly(10, 20, 30);
            assertThat(readValues(first, projected)).containsExactly(10, 20, 30);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"collect", "nested_update", "nested_partial_update"})
    void testOnlyNewArrayField(String function) throws Exception {
        Schema.Builder schema =
                aggregationSchema(
                        DataTypes.ROW(DataTypes.FIELD(0, "k", DataTypes.INT())), function);
        if (!"collect".equals(function)) {
            schema.option("fields.items.nested-key", "k");
        }
        catalog.createTable(identifier(), schema.build(), false);
        write(getTable(identifier()), items(1, GenericRow.of(1), GenericRow.of(2)));
        FileStoreTable table = addElementField("v");
        write(table, items(2, GenericRow.of(3, 30)));
        List<Integer> values = new ArrayList<>();
        try (RecordReader<InternalRow> reader = readItems(table, elementType(table).project("v"))) {
            reader.forEachRemaining(
                    row -> {
                        assertThat(row.isNullAt(0)).isFalse();
                        InternalArray array = row.getArray(0);
                        for (int i = 0; i < array.size(); i++) {
                            assertThat(array.isNullAt(i)).isFalse();
                            InternalRow item = array.getRow(i, 1);
                            values.add(item.isNullAt(0) ? null : item.getInt(0));
                        }
                    });
        }
        assertThat(values).containsExactly(null, null, 30);
    }

    @ParameterizedTest
    @ValueSource(strings = {"none", "lookup"})
    void testMixedSectionsWithSpillAndSequenceField(String changelog) throws Exception {
        Schema schema =
                aggregationSchema(pair(), "collect")
                        .column("seq", DataTypes.INT())
                        .option("sequence.field", "seq")
                        .option("changelog-producer", changelog)
                        .option("sort-spill-threshold", "2")
                        .build();
        FileStoreTable table = createTable(schema);
        // The first section spills without retractions. The second has just one run.
        for (int seq : new int[] {3, 1, 2, 4}) {
            GenericArray array = new GenericArray(new Object[] {GenericRow.of(seq, seq * 10)});
            write(table, GenericRow.of(seq == 4 ? 2 : 1, array, seq));
        }
        // The third section also spills, but must keep k to retract the second 5.
        GenericArray initial =
                new GenericArray(
                        new Object[] {
                            GenericRow.of(1, 5), GenericRow.of(2, 9), GenericRow.of(3, 5)
                        });
        write(table, GenericRow.of(3, initial, 1));
        GenericRow before =
                GenericRow.of(3, new GenericArray(new Object[] {GenericRow.of(3, 5)}), 2);
        before.setRowKind(RowKind.UPDATE_BEFORE);
        write(table, before);
        write(table, GenericRow.of(3, new GenericArray(new Object[] {GenericRow.of(3, 7)}), 3));
        DataSplit split = singleSplit(table);
        assertThat(split.dataFiles()).hasSize(7);
        RowType projected = elementType(table).project("v");
        try (RecordReader<InternalRow> reader =
                table.newRead()
                        .withReadType(itemsProjection(table, projected))
                        .withIOManager(ioManager)
                        .createReader(split)) {
            assertThat(readValues(reader, projected)).containsExactly(10, 20, 30, 40, 5, 9, 7);
        }
    }

    @Test
    void testProjectedNestedSequence() throws Exception {
        RowType element =
                DataTypes.ROW(
                        DataTypes.FIELD(0, "k", DataTypes.INT()),
                        DataTypes.FIELD(1, "v", DataTypes.INT()),
                        DataTypes.FIELD(2, "seq", DataTypes.INT()),
                        DataTypes.FIELD(3, "extra", DataTypes.INT()));
        Schema schema =
                aggregationSchema(element, "nested_update")
                        .option("fields.items.nested-key", "k")
                        .option("fields.items.nested-sequence-field", "seq")
                        .build();
        FileStoreTable table = createTable(schema);
        write(table, items(1, GenericRow.of(1, 10, 2, 100)));
        write(table, items(1, GenericRow.of(1, 20, 1, 200)));
        assertFullAndProjectedValues(table, 10);
    }

    private static DataSplit singleSplit(FileStoreTable table) throws Exception {
        List<Split> splits = table.newReadBuilder().newScan().plan().splits();
        assertThat(splits).hasSize(1);
        return (DataSplit) splits.get(0);
    }

    private static GenericRow items(int id, Object... elements) {
        return GenericRow.of(id, new GenericArray(elements));
    }

    private static RowType pair() {
        return DataTypes.ROW(
                DataTypes.FIELD(0, "k", DataTypes.INT()), DataTypes.FIELD(1, "v", DataTypes.INT()));
    }

    @Test
    void testRetainedArrayElements() throws Exception {
        FileStoreTable table = createCollectTable(pair(), true);
        for (int k = 1; k <= 2; k++) {
            write(table, items(1, GenericRow.of(k, k * 10)));
        }
        try (RecordReader<InternalRow> reader = readItems(table, elementType(table).project("v"))) {
            List<Integer> values = new ArrayList<>();
            reader.forEachRemaining(
                    row -> {
                        InternalArray array = row.getArray(0);
                        // Spark materializes both row views before it reads either value.
                        InternalRow first = array.getRow(0, 1);
                        InternalRow second = array.getRow(1, 1);
                        values.add(first.getInt(0));
                        values.add(second.getInt(0));
                    });
            assertThat(values).containsExactly(10, 20);
        }
    }

    @Test
    void testCloseReadersOnProjectionFailure() throws Exception {
        FileStoreTable table = createTable("collect");
        RowType invalid = DataTypes.ROW(elementType(table).getField("v").newName("invalid"));
        // TableTestBase checks for leaked streams after projection setup fails.
        assertThatThrownBy(() -> readValues(table, invalid))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Field name mismatch");
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testCollectVariant(boolean distinct) throws Exception {
        // Distinct needs the original variant. Plain collect can push extraction into Parquet.
        FileStoreTable table = createCollectTable(DataTypes.VARIANT(), distinct);
        for (int k = 1; k <= 2; k++) {
            write(table, items(1, GenericVariant.fromJson("{\"x\":" + k + "}")));
        }
        RowType projected =
                VariantMetadataUtils.VariantRowTypeBuilder.builder()
                        .field(DataTypes.INT(), "$.x", false, "UTC")
                        .build();
        assertThat(readValues(table, projected)).containsExactly(1, 2);
    }

    private static Stream<Arguments> anchorFields() {
        return Stream.of(
                Arguments.of(DataTypes.INT(), 10),
                Arguments.of(DataTypes.TIMESTAMP(6), Timestamp.fromEpochMillis(10)),
                Arguments.of(
                        DataTypes.DECIMAL(38, 0), Decimal.fromBigDecimal(BigDecimal.TEN, 38, 0)),
                Arguments.of(DataTypes.BIGINT(), 1L),
                Arguments.of(DataTypes.BINARY(8), new byte[8]),
                Arguments.of(DataTypes.VARBINARY(32), new byte[8]),
                Arguments.of(DataTypes.CHAR(8), BinaryString.fromString("abcdefgh")),
                Arguments.of(DataTypes.VARCHAR(32), BinaryString.fromString("abcdefgh")));
    }

    @ParameterizedTest
    @MethodSource("anchorFields")
    void testPruneWhenNoElementFieldMatches(DataType key, Object value) throws Exception {
        // Even a narrow array element may be repeated many times. Prefer the bounded leaf.
        RowType small = DataTypes.ROW(DataTypes.FIELD(1, "k", key));
        RowType type =
                DataTypes.ROW(
                        DataTypes.FIELD(0, "payload", DataTypes.BYTES()),
                        DataTypes.FIELD(2, "small", small),
                        DataTypes.FIELD(3, "huge", DataTypes.ARRAY(DataTypes.INT())));
        FileStoreTable table = createCollectTable(type, false);
        Random random = new Random(42);
        for (int i = 0; i < 2; i++) {
            byte[] payload = new byte[32768];
            random.nextBytes(payload);
            GenericArray huge = new GenericArray(random.ints(16384).toArray());
            write(table, items(1, GenericRow.of(payload, GenericRow.of(value), huge)));
        }
        table = addElementField("v");
        RowType element = elementType(table);
        assertAnchorPruned(table, element.copy(Collections.emptyList()));
        assertAnchorPruned(table, element.project("v"));
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testEmptyProjectionThroughCollection(boolean map) throws Exception {
        DataType only =
                map
                        ? DataTypes.MAP(DataTypes.INT(), payloadType())
                        : DataTypes.ARRAY(payloadType());
        RowType type = DataTypes.ROW(DataTypes.FIELD(0, "only", only));
        byte[] payload = new byte[32768];
        new Random(42).nextBytes(payload);
        GenericRow nested = GenericRow.of(1, 5, payload);
        Object value = map ? mapItem(1, nested) : new GenericArray(new Object[] {nested});
        FileStoreTable table = createCollectTable(type, false);
        for (int i = 0; i < 2; i++) {
            write(table, items(1, GenericRow.of(value)));
        }
        assertAnchorPruned(table, elementType(table).copy(Collections.emptyList()));
    }

    private void assertAnchorPruned(FileStoreTable table, RowType requested) throws Exception {
        CountingFileIO io = new CountingFileIO();
        table = FileStoreTableFactory.create(io, table.location());
        List<Integer> sizes = new ArrayList<>();
        try (RecordReader<InternalRow> reader = readItems(table, requested)) {
            reader.forEachRemaining(
                    row -> {
                        InternalArray array = row.getArray(0);
                        sizes.add(array.size());
                        for (int i = 0; i < array.size(); i++) {
                            InternalRow item = array.getRow(i, requested.getFieldCount());
                            assertThat(item.getFieldCount()).isEqualTo(requested.getFieldCount());
                            if (requested.getFieldCount() > 0) {
                                assertThat(item.isNullAt(0)).isTrue();
                            }
                        }
                    });
        }
        assertThat(sizes).containsExactly(2);
        assertThat(io.bytes).isBetween(1L, 32768L);
    }

    @ParameterizedTest
    @ValueSource(strings = {"collect", "nested_update"})
    void testPruneWithoutRetracts(String function) throws Exception {
        assertSnapshotPruned(aggregationSchema(payloadType(), function), true, "v");
    }

    @ParameterizedTest
    @ValueSource(strings = {"collect", "nested_update"})
    void testPostponePruningWithoutRetracts(String function) throws Exception {
        FileStoreTable table = createPostponeTable(payloadType(), function);
        FileStoreTable real = table.copy(Collections.singletonMap("bucket", "1"));
        writeOverlappingFiles(real);
        write(table, items(0, GenericRow.of(2, 7, new byte[0])));

        CountingFileIO io = new CountingFileIO();
        table = FileStoreTableFactory.create(io, table.location());
        RowType element = elementType(table);
        List<Integer> expected = readPostponeValues(table, element);
        assertThat(expected).hasSize(129).containsOnlyOnce(7);
        long full = io.bytes;
        io.bytes = 0;
        RowType projected = element.project("v");
        assertThat(readPostponeValues(table, projected)).isEqualTo(expected);
        assertThat(io.bytes).isBetween(1L, full / 2);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testPostponeRetractNeedsFullElement(boolean retractInPostpone) throws Exception {
        FileStoreTable table = createPostponeTable(pair(), "collect");
        FileStoreTable real = table.copy(Collections.singletonMap("bucket", "1"));
        write(real, items(1, GenericRow.of(1, 5), GenericRow.of(2, 9), GenericRow.of(3, 5)));
        GenericRow before = items(1, GenericRow.of(3, 5));
        before.setRowKind(RowKind.UPDATE_BEFORE);
        write(retractInPostpone ? table : real, before);
        write(retractInPostpone ? real : table, items(1, GenericRow.of(4, 7)));

        RowType element = elementType(table);
        assertThat(readPostponeValues(table, element.project("v"))).containsExactly(5, 9, 7);
    }

    private FileStoreTable createPostponeTable(DataType element, String function) throws Exception {
        Schema schema =
                aggregationSchema(element, function)
                        .option("bucket", "-2")
                        .option("postpone.merge-on-read", "true")
                        .build();
        return createTable(schema);
    }

    private List<Integer> readPostponeValues(FileStoreTable table, RowType requested)
            throws Exception {
        PostponeMergeReadBuilder builder =
                PostponeMergeReadBuilder.create(table, null)
                        .get()
                        .withReadType(itemsProjection(table, requested));
        PostponeMergePlan plan = builder.plan();
        PostponeMergeRead read = builder.newRead();
        read.withIOManager(ioManager);
        try (RecordReader<InternalRow> reader =
                read.createBucketMergeReader(
                        plan.realSplits().get(0),
                        read.createPostponeReader(plan.postponeSplits().get(0)))) {
            return readValues(reader, requested);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"collect", "nested_update"})
    void testStreamingOverwritePruning(String function) throws Exception {
        Schema schema =
                aggregationSchema(payloadType(), function)
                        .option("streaming-read-overwrite", "true")
                        .build();
        FileStoreTable table = createTable(schema);
        writeOverlappingFiles(table);
        StreamTableScan scan = table.newReadBuilder().newStreamScan();
        scan.plan();
        overwriteRow(table, items(100, GenericRow.of(2, 5, new byte[0])));
        List<Split> splits = scan.plan().splits();
        assertThat(splits).hasSize(1);
        IncrementalSplit split = (IncrementalSplit) splits.get(0);
        assertThat(split.isStreaming()).isTrue();
        assertThat(split.beforeFiles()).hasSize(2);
        assertThat(split.afterFiles()).hasSize(1);
        assertSplitPruned(table, split, new CountingFileIO(), 129, "v");
    }

    @ParameterizedTest
    @CsvSource({"collect, false", "nested_update, false", "collect, true", "nested_update, true"})
    void testPruneWithDeletionVector(String function, boolean disjoint) throws Exception {
        Schema schema =
                aggregationSchema(payloadType(), function)
                        .option("deletion-vectors.enabled", "true")
                        .option("deletion-vectors.merge-on-read", "true")
                        .build();
        FileStoreTable table = createTable(schema);
        writeOverlappingFiles(table);
        if (disjoint) {
            write(table, items(100, GenericRow.of(2, 5, new byte[0])));
        }
        DataSplit initial = singleSplit(table);
        assertThat(initial.deletionFiles().get()).containsOnlyNulls();
        assertSplitPruned(table, initial, new CountingFileIO(), disjoint ? 129 : 128, "v");
        commitDeletionVector(table, initial);
        DataSplit split = singleSplit(table);
        assertThat(split.deletionFiles().get()).anyMatch(f -> f != null);
        assertSplitPruned(table, split, new CountingFileIO(), disjoint ? 128 : 127, "v");
        ChainSplit chain = ChainSplit.from(split, "main");
        if (disjoint) {
            assertSplitPruned(table, chain, new CountingFileIO(), 128, "v");
        } else {
            // The chain reader exposes the DV as a DELETE. Equal v values have different keys.
            assertThat(readValues(asChainTable(table), chain, elementType(table).project("v")))
                    .hasSize(127)
                    .containsOnly(5);
        }
    }

    private static void commitDeletionVector(FileStoreTable table, DataSplit split)
            throws Exception {
        // Delete the first row in the most recent file, either overlapping or disjoint.
        DataFileMeta file =
                split.dataFiles().stream()
                        .max(Comparator.comparingLong(DataFileMeta::maxSequenceNumber))
                        .get();
        BucketedDvMaintainer dv =
                BucketedDvMaintainer.factory(table.store().newIndexFileHandler())
                        .create(split.partition(), split.bucket(), Collections.emptyList());
        dv.notifyNewDeletion(file.fileName(), 0);
        DataIncrement increment =
                DataIncrement.indexIncrement(
                        Collections.singletonList(dv.writeDeletionVectorsIndex().get()));
        try (BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
            commit.commit(
                    Collections.singletonList(
                            new CommitMessageImpl(
                                    split.partition(),
                                    split.bucket(),
                                    1,
                                    increment,
                                    CompactIncrement.emptyIncrement())));
        }
    }

    @Test
    void testPruneLookupWithoutRetracts() throws Exception {
        Schema.Builder schema =
                aggregationSchema(payloadType(), "collect").option("changelog-producer", "lookup");
        assertSnapshotPruned(schema, true, "v");
    }

    @ParameterizedTest
    @CsvSource({"collect, none", "collect, lookup", "nested_update, none"})
    void testPruneWithDisjointDelete(String function, String changelog) throws Exception {
        Schema schema =
                aggregationSchema(payloadType(), function)
                        .option("changelog-producer", changelog)
                        .build();
        FileStoreTable table = createTable(schema);
        writeOverlappingFiles(table);
        // A delete outside the overlapping key range [0, 63] cannot retract any of its elements.
        GenericRow delete = GenericRow.of(105, null);
        delete.setRowKind(RowKind.DELETE);
        write(table, delete);
        DataSplit split = singleSplit(table);
        assertThat(split.dataFiles()).hasSize(3);
        assertThat(split.dataFiles()).anyMatch(file -> file.deleteRowCount().orElse(0L) > 0);
        assertPruned(table, Collections.emptyMap(), "v");
        assertSplitPruned(table, ChainSplit.from(split, "main"), new CountingFileIO(), 128, "v");
    }

    @ParameterizedTest
    @ValueSource(strings = {"nested_update", "nested_partial_update"})
    void testPruneWithNestedKey(String function) throws Exception {
        Schema.Builder schema =
                aggregationSchema(payloadType(), function).option("fields.items.nested-key", "k");
        assertSnapshotPruned(schema, true, "k", "v");
    }

    @Test
    void testPruneDisjointRuns() throws Exception {
        Schema.Builder schema =
                aggregationSchema(payloadType(), "collect").option("fields.items.distinct", "true");
        assertSnapshotPruned(schema, false, "v");
    }

    @Test
    void testPruneIgnoringRetracts() throws Exception {
        Schema schema =
                aggregationSchema(payloadType(), "collect")
                        .option("fields.items.ignore-retract", "true")
                        .build();
        FileStoreTable table = createTable(schema);
        writeOverlappingFiles(table);
        // Exercise the explicit option even when the file statistics contain a retraction.
        GenericRow before = items(0, GenericRow.of(1, 5, new byte[0]));
        before.setRowKind(RowKind.UPDATE_BEFORE);
        write(table, before);
        assertThat(singleSplit(table).dataFiles())
                .anyMatch(file -> file.deleteRowCount().orElse(0L) > 0);
        assertPruned(table, Collections.emptyMap(), "v");
    }

    private void assertSnapshotPruned(Schema.Builder schema, boolean overlap, String... fields)
            throws Exception {
        FileStoreTable table = createTable(schema.build());
        Random random = new Random(42);
        writePayload(table, random, 0, 0);
        writePayload(table, random, overlap ? 0 : 64, 1);
        DataSplit split = singleSplit(table);
        assertThat(split.rawConvertible()).isFalse();
        assertThat(split.dataFiles()).hasSize(2);
        assertThat(split.dataFiles())
                .allSatisfy(file -> assertThat(file.deleteRowCount()).contains(0L));
        assertPruned(table, Collections.emptyMap(), fields);
        assertSplitPruned(table, ChainSplit.from(split, "main"), new CountingFileIO(), 128, fields);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testChainSnapshotPruning(boolean mixed) throws Exception {
        FileStoreTable table = createCollectTable(payloadType(), true);
        Random random = new Random(42);
        if (mixed) {
            // Equal v values must still be distinguished in the overlapping section.
            writePayload(table, random, 0, 1);
            writePayload(table, random, 0, 2);
        }
        writePayload(table, random, 64, 3);
        DataSplit split = singleSplit(table);
        CountingFileIO io = new CountingFileIO();
        io.onlyFile =
                split.dataFiles().stream()
                        .filter(file -> file.minKey().getInt(0) == 64)
                        .findFirst()
                        .get()
                        .fileName();
        assertSplitPruned(table, ChainSplit.from(split, "main"), io, mixed ? 192 : 64, "v");
    }

    private static FileStoreTable asChainTable(FileStoreTable table) {
        Map<String, String> options = new HashMap<>();
        options.put("scan.fallback-snapshot-branch", "main");
        options.put("scan.fallback-delta-branch", "delta");
        return table.copy(options);
    }

    private void assertSplitPruned(
            FileStoreTable table, Split split, CountingFileIO io, int expected, String... fields)
            throws Exception {
        table = FileStoreTableFactory.create(io, table.location());
        if (split instanceof ChainSplit) {
            table = asChainTable(table);
        }
        RowType element = elementType(table);
        assertThat(readValues(table, split, element)).hasSize(expected);
        long full = io.bytes;
        io.bytes = 0;
        assertThat(readValues(table, split, element.project(fields)))
                .hasSize(expected)
                .containsOnly(5);
        assertThat(io.bytes).isBetween(1L, full / 2);
    }

    private void writeOverlappingFiles(FileStoreTable table) throws Exception {
        Random random = new Random(42);
        writePayload(table, random, 0, 0);
        writePayload(table, random, 0, 1);
    }

    private void writePayload(FileStoreTable table, Random random, int start, int key)
            throws Exception {
        InternalRow[] rows = new InternalRow[64];
        for (int i = 0; i < rows.length; i++) {
            byte[] payload = new byte[32 * 1024];
            random.nextBytes(payload);
            rows[i] = items(start + i, GenericRow.of(key, 5, payload));
        }
        write(table, rows);
    }

    private static RowType payloadType() {
        return DataTypes.ROW(
                DataTypes.FIELD(0, "k", DataTypes.INT()),
                DataTypes.FIELD(1, "v", DataTypes.INT()),
                DataTypes.FIELD(2, "payload", DataTypes.BYTES()));
    }

    @ParameterizedTest
    @ValueSource(strings = {"delta", "changelog"})
    void testPruneArrayWithoutMerge(String mode) throws Exception {
        Schema schema =
                aggregationSchema(payloadType(), "collect")
                        .option("changelog-producer", "input")
                        .build();
        FileStoreTable table = createTable(schema);
        Random random = new Random(42);
        InternalRow[] rows = new InternalRow[128];
        for (int i = 0; i < rows.length; i++) {
            byte[] payload = new byte[32 * 1024];
            random.nextBytes(payload);
            rows[i] = items(i, GenericRow.of(i, 5, payload));
        }
        write(table, rows);
        Map<String, String> options = new HashMap<>();
        options.put("incremental-between", "0,1");
        options.put("incremental-between-scan-mode", mode);
        assertPruned(table, options, "v");
    }

    private void assertPruned(FileStoreTable table, Map<String, String> options, String... fields)
            throws Exception {
        CountingFileIO io = new CountingFileIO();
        table = FileStoreTableFactory.create(io, table.location()).copy(options);
        RowType element = elementType(table);
        assertThat(readValues(table, element)).hasSize(128);
        long full = io.bytes;
        io.bytes = 0;
        assertThat(readValues(table, element.project(fields))).hasSize(128).containsOnly(5);
        // A projected read should skip the incompressible payload column.
        assertThat(full).isGreaterThan(0L);
        assertThat(io.bytes).isBetween(1L, full / 2);
    }

    private static class CountingFileIO extends TraceableFileIO {
        private long bytes;
        private int schemaOpens;
        private String onlyFile;

        @Override
        public SeekableInputStream newInputStream(Path path) throws IOException {
            SeekableInputStream input = super.newInputStream(path);
            if (path.getName().startsWith("schema-")) {
                schemaOpens++;
            }
            if (!path.getName().endsWith(".parquet")
                    || (onlyFile != null && !onlyFile.equals(path.getName()))) {
                return input;
            }
            return new SeekableInputStreamWrapper(input) {
                @Override
                public int read() throws IOException {
                    int value = super.read();
                    if (value >= 0) {
                        bytes++;
                    }
                    return value;
                }

                @Override
                public int read(byte[] buffer, int offset, int length) throws IOException {
                    int n = super.read(buffer, offset, length);
                    bytes += Math.max(n, 0);
                    return n;
                }
            };
        }
    }

    private static Schema.Builder aggregationSchema(DataType element, String function) {
        return Schema.newBuilder()
                .column("id", DataTypes.INT())
                .column("items", DataTypes.ARRAY(element))
                .primaryKey("id")
                .option("bucket", "1")
                .option("file.format", "parquet")
                .option("write-only", "true")
                .option("merge-engine", "aggregation")
                .option("fields.items.aggregate-function", function);
    }

    private FileStoreTable createTable(Schema schema) throws Exception {
        catalog.createTable(identifier(), schema, false);
        return getTable(identifier());
    }

    private static FileStoreTable atSnapshot(FileStoreTable table, long snapshotId) {
        return table.copy(Collections.singletonMap("scan.snapshot-id", String.valueOf(snapshotId)));
    }

    private FileStoreTable addElementField(String name) throws Exception {
        catalog.alterTable(
                identifier(),
                SchemaChange.addColumn(
                        new String[] {"items", "element", name}, DataTypes.INT(), null, null),
                false);
        return getTable(identifier());
    }

    private FileStoreTable createCollectTable(DataType element, boolean distinct) throws Exception {
        Schema schema =
                aggregationSchema(element, "collect")
                        .option("fields.items.distinct", Boolean.toString(distinct))
                        .build();
        return createTable(schema);
    }

    private FileStoreTable createTable(String function) throws Exception {
        Schema.Builder schema = aggregationSchema(pair(), function);
        if ("collect".equals(function)) {
            schema.option("fields.items.distinct", "true");
        } else {
            schema.option("fields.items.nested-key", "k");
        }
        FileStoreTable table = createTable(schema.build());
        for (int key = 1; key <= 2; key++) {
            write(table, items(1, GenericRow.of(key, 5)));
        }
        return table;
    }

    private void assertFullAndProjectedValues(FileStoreTable table, Integer... expected)
            throws Exception {
        RowType element = elementType(table);
        assertThat(readValues(table, element)).containsExactly(expected);
        assertThat(readValues(table, element.project("v"))).containsExactly(expected);
    }

    private static RowType elementType(FileStoreTable table) {
        ArrayType array = (ArrayType) table.rowType().getField("items").type();
        return (RowType) array.getElementType();
    }

    private static RowType itemsProjection(FileStoreTable table, DataType element) {
        DataField items = table.rowType().getField("items");
        return DataTypes.ROW(items.newType(DataTypes.ARRAY(element)));
    }

    private static RecordReader<InternalRow> readItems(FileStoreTable table, DataType element)
            throws Exception {
        ReadBuilder builder = table.newReadBuilder().withReadType(itemsProjection(table, element));
        return builder.newRead().createReader(builder.newScan().plan());
    }

    private List<Integer> readValues(FileStoreTable table, RowType element) throws Exception {
        try (RecordReader<InternalRow> reader = readItems(table, element)) {
            return readValues(reader, element);
        }
    }

    private List<Integer> readValues(FileStoreTable table, Split split, RowType element)
            throws Exception {
        RowType requested = itemsProjection(table, element);
        try (RecordReader<InternalRow> reader =
                table.newRead().withReadType(requested).createReader(split)) {
            return readValues(reader, element);
        }
    }

    private List<Integer> readValues(RecordReader<InternalRow> reader, RowType element)
            throws Exception {
        int index = element.getFieldCount() == 1 ? 0 : element.getFieldIndex("v");
        return readValues(reader, element, index);
    }

    private List<Integer> readValues(RecordReader<InternalRow> reader, RowType element, int index)
            throws Exception {
        List<Integer> values = new ArrayList<>();
        reader.forEachRemaining(
                row -> {
                    InternalArray array = row.getArray(0);
                    for (int i = 0; i < array.size(); i++) {
                        values.add(array.getRow(i, element.getFieldCount()).getInt(index));
                    }
                });
        return values;
    }
}
