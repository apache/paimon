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

import org.apache.paimon.KeyValue;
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
import org.apache.paimon.mergetree.compact.ConcatRecordReader;
import org.apache.paimon.operation.MergeFileSplitRead;
import org.apache.paimon.options.Options;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.reader.ReaderSupplier;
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
import org.apache.paimon.table.source.TableRead;
import org.apache.paimon.table.source.splitread.IncrementalDiffSplitRead;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.MapType;
import org.apache.paimon.types.MultisetType;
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
        assertFullAndProjectedValues(createTable(function, 1), 5, 5);
    }

    @ParameterizedTest
    @ValueSource(strings = {"collect", "nested_update", "nested_partial_update"})
    void testProjectArrayAfterIncrementalDiff(String function) throws Exception {
        // Disjoint keys keep the DIFF one-sided even when the planner retains overlapping files.
        assertFullAndProjectedValues(diffBetweenFirstTwoSnapshots(createTable(function, 2)), 5);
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
    @CsvSource({"collect, true", "collect, false", "nested_update, false"})
    void testPruneOneSidedDiff(String function, boolean distinct) throws Exception {
        Schema.Builder schema = aggregationSchema(payloadType(), function);
        if ("collect".equals(function)) {
            schema.option("fields.items.distinct", Boolean.toString(distinct));
        }
        FileStoreTable table = createTable(schema.build());
        writePayload(table, new Random(42), 0, 1);
        CountingFileIO io = new CountingFileIO();
        FileStoreTable source = FileStoreTableFactory.create(io, table.location());
        RowType element = elementType(table).project("k", "v");
        RowType projection = itemsProjection(source, element);
        // Even distinct collect can prune a single run. Overlapping runs without
        // retracts can still prune when the aggregate only appends elements.
        for (int runs = 1; runs <= (distinct ? 1 : 2); runs++) {
            if (runs == 2) {
                writePayload(table, new Random(43), 0, 2);
            }
            io.bytes = 0;
            try (RecordReader<InternalRow> reader = readSnapshotOrDiff(source, projection, true)) {
                assertThat(readValues(reader, element)).hasSize(64 * runs).containsOnly(5);
            }
            assertThat(io.bytes).isBetween(1L, 32L * 1024);
        }
    }

    private static GenericRow sequencedItem(int id, int value, Object sequence) {
        return GenericRow.of(
                id, new GenericArray(new Object[] {GenericRow.of(1, value)}), sequence);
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

    @ParameterizedTest
    @ValueSource(strings = {"collect", "nested_update", "nested_partial_update"})
    void testOneSidedDiffExtractsVariantAfterAggregation(String function) throws Exception {
        boolean collect = "collect".equals(function);
        DataType element =
                collect
                        ? DataTypes.VARIANT()
                        : DataTypes.ROW(
                                DataTypes.FIELD(0, "k", DataTypes.INT()),
                                DataTypes.FIELD(1, "doc", DataTypes.VARIANT()));
        Schema.Builder schema = aggregationSchema(element, function);
        if (collect) {
            schema.option("fields.items.count-limit", "1");
        } else {
            schema.option("fields.items.nested-key", "k");
        }
        FileStoreTable table = createTable(schema.build());
        GenericVariant good = GenericVariant.fromJson("{\"x\":2}");
        GenericVariant bad = GenericVariant.fromJson("{\"x\":\"bad\"}");
        write(table, items(0, collect ? good : GenericRow.of(1, good)));
        // Limited collect keeps the first element. Both keyed updates keep the last.
        write(table, items(1, collect ? good : GenericRow.of(1, bad)));
        write(table, items(1, collect ? bad : GenericRow.of(1, good)));

        RowType path = strictVariantPath();
        RowType requested =
                collect ? path : DataTypes.ROW(elementType(table).getField("doc").newType(path));
        List<Integer> values = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                readItems(diffFromFirstSnapshot(table, 3), requested)) {
            reader.forEachRemaining(
                    row -> {
                        InternalRow value = row.getArray(0).getRow(0, 1);
                        values.add(collect ? value.getInt(0) : value.getRow(0, 1).getInt(0));
                    });
        }
        assertThat(values).containsExactly(2);
    }

    @Test
    void testOneSidedDiffExtractsDroppedVariantAfterCollect() throws Exception {
        RowType element =
                DataTypes.ROW(
                        DataTypes.FIELD(0, "k", DataTypes.INT()),
                        DataTypes.FIELD(1, "doc", DataTypes.VARIANT()));
        FileStoreTable table =
                createTable(
                        aggregationSchema(element, "collect")
                                .option("fields.items.distinct", "false")
                                .option("fields.items.count-limit", "1")
                                .build());
        GenericVariant good = GenericVariant.fromJson("{\"x\":2}");
        write(table, items(0, GenericRow.of(1, good)));
        write(table, items(1, GenericRow.of(1, good)));
        // The second file is on the same side of the DIFF, but collect discards its value.
        write(table, items(1, GenericRow.of(1, GenericVariant.fromJson("{\"x\":\"bad\"}"))));
        RowType saved =
                DataTypes.ROW(elementType(table).getField("doc").newType(strictVariantPath()));
        catalog.alterTable(
                identifier(),
                SchemaChange.dropColumn(new String[] {"items", "element", "doc"}),
                false);

        List<Integer> values = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                readItems(diffFromFirstSnapshot(getTable(identifier()), 3), saved)) {
            reader.forEachRemaining(
                    row -> values.add(row.getArray(0).getRow(0, 1).getRow(0, 1).getInt(0)));
        }
        assertThat(values).containsExactly(2);
    }

    @Test
    void testDiffSkipsVariantExtractionForDiscardedDelete() throws Exception {
        FileStoreTable table = createCollectTable(DataTypes.VARIANT(), true);
        write(table, items(1, GenericVariant.fromJson("{\"x\":\"bad\"}")));
        try (BatchTableCommit commit = table.newBatchWriteBuilder().withOverwrite().newCommit()) {
            commit.commit(Collections.emptyList());
        }
        assertThat(readValues(diffBetweenFirstTwoSnapshots(table), strictVariantPath())).isEmpty();
    }

    private static RowType strictVariantPath() {
        return VariantMetadataUtils.VariantRowTypeBuilder.builder()
                .field(DataTypes.INT(), "$.x", true, "UTC")
                .build();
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

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testDiffPreservesParentRow(boolean savedLayout) throws Exception {
        FileStoreTable table =
                createTable(aggregationSchema(pair(), "collect").column("metric", pair()).build());
        write(table, sequencedItem(1, 10, GenericRow.of(1, 20)));
        catalog.alterTable(
                identifier(),
                Arrays.asList(
                        SchemaChange.addColumn(
                                new String[] {"metric", "x"}, DataTypes.INT(), null, null),
                        SchemaChange.dropColumn(new String[] {"metric", "k"}),
                        SchemaChange.dropColumn(new String[] {"metric", "v"})),
                false);
        FileStoreTable current = getTable(identifier());
        overwriteRow(current, sequencedItem(1, 10, null));

        // The array did not change. The old metric is ROW(NULL), the new metric is NULL.
        RowType element = elementType(current).project("v");
        RowType projection =
                DataTypes.ROW(
                        itemsProjection(current, element).getField("items"),
                        (savedLayout ? table : current).rowType().getField("metric"));
        FileStoreTable diff = diffBetweenFirstTwoSnapshots(current);
        Split split = diff.newReadBuilder().newScan().plan().splits().get(0);
        try (RecordReader<InternalRow> reader =
                        diff.newRead().withReadType(projection).createReader(split);
                RecordReader<InternalRow> preset =
                        projectedDiff(current, split, projection, projection)) {
            List<Boolean> nulls = new ArrayList<>();
            reader.forEachRemaining(row -> nulls.add(row.isNullAt(1)));
            assertThat(nulls).containsExactly(true);
            assertThat(readValues(preset, element)).containsExactly(10);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testRejectSelectedKeysWithoutShredding(boolean diff) throws Exception {
        FileStoreTable table =
                createTable(
                        aggregationSchema(pair(), "collect")
                                .option("fields.items.distinct", "true")
                                .column(
                                        "metrics",
                                        DataTypes.MAP(DataTypes.INT().notNull(), DataTypes.INT()))
                                .build());
        for (int i = 0; i < 2; i++) {
            write(table, sequencedItem(1, i, new GenericMap(Collections.singletonMap(i, 12))));
        }
        DataField selected =
                MapSelectedKeysMetadataUtils.withSelectedKeys(
                        table.rowType().getField("metrics"),
                        DataTypes.ROW(DataTypes.FIELD(0, "0", DataTypes.INT())),
                        Collections.singletonList("1"));
        RowType projection =
                DataTypes.ROW(
                        itemsProjection(table, elementType(table).project("v")).getField("items"),
                        selected);
        FileStoreTable source = diff ? diffBetweenFirstTwoSnapshots(table) : table;
        assertThatThrownBy(
                        () -> {
                            ReadBuilder read = source.newReadBuilder().withReadType(projection);
                            try (RecordReader<InternalRow> reader =
                                    read.newRead().createReader(read.newScan().plan())) {
                                reader.forEachRemaining(row -> row.getRow(1, 1));
                            }
                        })
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("shared-shredding");
    }

    @ParameterizedTest
    @ValueSource(strings = {"snapshot", "insert", "overwrite"})
    void testRejectChangedSelectedMapValue(String mode) throws Exception {
        FileStoreTable table =
                createTable(
                        aggregationSchema(pair(), "collect")
                                .column(
                                        "metrics",
                                        DataTypes.MAP(DataTypes.STRING().notNull(), pair()))
                                .option("fields.metrics.map.storage-layout", "shared-shredding")
                                .option("fields.metrics.aggregate-function", "merge_map")
                                .build());
        DataField map = table.rowType().getField("metrics");
        DataType value = ((MapType) map.type()).getValueType();
        RowType projection =
                DataTypes.ROW(
                        MapSelectedKeysMetadataUtils.withSelectedKeys(
                                map,
                                DataTypes.ROW(DataTypes.FIELD(0, "0", value)),
                                Collections.singletonList("visible")),
                        itemsProjection(table, elementType(table).project("v")).getField("items"));
        BinaryString key = BinaryString.fromString("visible");
        write(
                table,
                sequencedItem(
                        1, 7, new GenericMap(Collections.singletonMap(key, GenericRow.of(5, 1)))));
        catalog.alterTable(
                identifier(),
                SchemaChange.addColumn(
                        new String[] {"metrics", "value", "extra"},
                        DataTypes.INT(),
                        null,
                        SchemaChange.Move.first("extra")),
                false);
        FileStoreTable current = getTable(identifier());
        GenericMap metrics =
                new GenericMap(Collections.singletonMap(key, GenericRow.of(999, 20, 2)));
        if ("overwrite".equals(mode)) {
            overwriteRow(current, sequencedItem(1, 7, metrics));
        } else {
            write(current, sequencedItem("insert".equals(mode) ? 2 : 1, 7, metrics));
        }
        // Returning the complete value would interpret extra as k and k as v.
        FileStoreTable source =
                "snapshot".equals(mode) ? current : diffBetweenFirstTwoSnapshots(current);
        ReadBuilder read = source.newReadBuilder().withReadType(projection);
        assertThatThrownBy(
                        () -> {
                            try (RecordReader<InternalRow> reader =
                                    read.newRead().createReader(read.newScan().plan())) {
                                reader.forEachRemaining(row -> row.getRow(0, 1));
                            }
                        })
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("does not support pruning MAP value fields");
    }

    @ParameterizedTest
    @CsvSource({
        "last_value, overwrite",
        "merge_map, insert",
        "merge_map, merge",
        "merge_map_with_keytime, insert",
        "merge_map_with_keytime, merge"
    })
    void testDiffWithArrayAndSelectedMapKeys(String function, String operation) throws Exception {
        boolean overwrite = "overwrite".equals(operation);
        boolean merge = "merge".equals(operation);
        boolean keyTime = "merge_map_with_keytime".equals(function);
        Schema schema =
                aggregationSchema(pair(), "collect")
                        .column(
                                "metrics",
                                DataTypes.MAP(
                                        DataTypes.STRING().notNull(),
                                        keyTime ? pair() : DataTypes.BIGINT()))
                        .option("fields.metrics.map.storage-layout", "shared-shredding")
                        .option("fields.metrics.aggregate-function", function)
                        .build();
        FileStoreTable table = createTable(schema);
        Map<BinaryString, Object> metrics = new HashMap<>();
        metrics.put(BinaryString.fromString("visible"), keyTime ? GenericRow.of(5, 1) : 5L);
        metrics.put(BinaryString.fromString("hidden"), keyTime ? GenericRow.of(10, 1) : 10L);
        GenericArray items = new GenericArray(new Object[] {GenericRow.of(1, 7)});
        write(table, GenericRow.of(1, items, new GenericMap(metrics)));
        metrics.put(BinaryString.fromString("hidden"), keyTime ? GenericRow.of(20, 1) : 20L);
        if (overwrite) {
            overwriteRow(table, GenericRow.of(1, items, new GenericMap(metrics)));
        } else {
            write(table, GenericRow.of(2, items, new GenericMap(metrics)));
            if (merge) {
                // The selected key only exists in the first file of the new key's section.
                metrics.remove(BinaryString.fromString("visible"));
                GenericArray next = new GenericArray(new Object[] {GenericRow.of(2, 8)});
                write(table, GenericRow.of(2, next, new GenericMap(metrics)));
            }
        }
        DataType valueType = ((MapType) table.rowType().getField("metrics").type()).getValueType();
        RowType keys =
                DataTypes.ROW(
                        DataTypes.FIELD(0, "0", valueType), DataTypes.FIELD(1, "1", valueType));
        RowType projection =
                DataTypes.ROW(
                        MapSelectedKeysMetadataUtils.withSelectedKeys(
                                table.rowType().getField("metrics"),
                                keys,
                                Arrays.asList("missing", "visible")),
                        itemsProjection(table, elementType(table).project("v")).getField("items"));
        FileStoreTable diff = diffFromFirstSnapshot(table, merge ? 3 : 2);
        ReadBuilder read = diff.newReadBuilder().withReadType(projection);
        IncrementalSplit split = (IncrementalSplit) read.newScan().plan().splits().get(0);
        assertThat(split.beforeFiles()).hasSize(overwrite ? 1 : 0);
        assertThat(split.afterFiles()).hasSize(merge ? 2 : 1);
        assertSelectedMapKeys(read.newRead().createReader(split), merge, keyTime);
        assertSelectedMapKeys(projectedDiff(diff, split, projection, projection), merge, keyTime);
    }

    @Test
    void testDiffOldSelectedKeyWithWidenedValue() throws Exception {
        FileStoreTable table =
                createTable(
                        aggregationSchema(pair(), "collect")
                                .column(
                                        "metrics",
                                        DataTypes.MAP(
                                                DataTypes.STRING().notNull(), DataTypes.INT()))
                                .option("fields.metrics.map.storage-layout", "shared-shredding")
                                .option("fields.metrics.aggregate-function", "last_value")
                                .build());
        BinaryString visible = BinaryString.fromString("visible");
        write(table, sequencedItem(1, 7, new GenericMap(Collections.singletonMap(visible, 5))));
        RowType projection =
                DataTypes.ROW(
                        MapSelectedKeysMetadataUtils.withSelectedKeys(
                                table.rowType().getField("metrics"),
                                DataTypes.ROW(DataTypes.FIELD(0, "0", DataTypes.INT())),
                                Collections.singletonList("visible")),
                        itemsProjection(table, elementType(table).project("v")).getField("items"));
        catalog.alterTable(
                identifier(),
                SchemaChange.updateColumnType(
                        new String[] {"metrics", "value"}, DataTypes.BIGINT(), false),
                false);
        FileStoreTable current = getTable(identifier());
        overwriteRow(
                current,
                sequencedItem(1, 8, new GenericMap(Collections.singletonMap(visible, 6L))));
        List<Split> splits =
                diffBetweenFirstTwoSnapshots(current).newReadBuilder().newScan().plan().splits();
        TableRead read = table.newReadBuilder().withReadType(projection).newRead();
        List<Integer> results = new ArrayList<>();
        try (RecordReader<InternalRow> rows = read.createReader(splits)) {
            rows.forEachRemaining(r -> results.add(r.getRow(0, 1).getInt(0)));
        }
        assertThat(results).containsExactly(6);
    }

    private static void assertSelectedMapKeys(
            RecordReader<InternalRow> reader, boolean merge, boolean keyTime) throws Exception {
        List<Long> values = new ArrayList<>();
        try (RecordReader<InternalRow> rows = reader) {
            rows.forEachRemaining(
                    row -> {
                        InternalRow selected = row.getRow(0, 2);
                        assertThat(selected.isNullAt(0)).isTrue();
                        values.add(keyTime ? selected.getRow(1, 2).getInt(0) : selected.getLong(1));
                        InternalArray items = row.getArray(1);
                        assertThat(items.size()).isEqualTo(merge ? 2 : 1);
                        assertThat(items.getRow(0, 1).getInt(0)).isEqualTo(7);
                        if (merge) {
                            assertThat(items.getRow(1, 1).getInt(0)).isEqualTo(8);
                        }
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

    @ParameterizedTest
    @CsvSource({"false, 1", "false, 2", "true, 1"})
    void testDiffWithRenamedTopLevelArray(boolean overwrite, int secondId) throws Exception {
        FileStoreTable table = createCollectTable(pair(), false);
        write(table, items(1, GenericRow.of(1, 10)));
        RowType previous = itemsProjection(table, elementType(table).project("v"));
        catalog.alterTable(identifier(), SchemaChange.renameColumn("items", "events"), false);
        FileStoreTable current = getTable(identifier());
        if (overwrite) {
            overwriteRow(current, items(1, GenericRow.of(2, 20)));
        } else {
            write(current, items(secondId, GenericRow.of(2, 20)));
        }

        DataField events = current.rowType().getField("events");
        assertThat(events.id()).isEqualTo(previous.getField("items").id());
        RowType renamed = DataTypes.ROW(events.newType(previous.getTypeAt(0)));
        FileStoreTable diff = diffBetweenFirstTwoSnapshots(current);
        IncrementalSplit split =
                (IncrementalSplit) diff.newReadBuilder().newScan().plan().splits().get(0);
        // With same-key appends the planner may retain the shared file. Compare the same split.
        RowType full = (RowType) ((ArrayType) events.type()).getElementType();
        List<Integer> expected;
        try (RecordReader<InternalRow> reader =
                diff.newRead().withReadType(DataTypes.ROW(events)).createReader(split)) {
            expected = readValues(reader, full);
        }
        assertThat(expected)
                .containsExactly(
                        split.afterFiles().size() == 2
                                ? new Integer[] {10, 20}
                                : new Integer[] {20});
        RowType value = full.project("v");
        for (RowType projection : Arrays.asList(renamed, previous)) {
            try (RecordReader<InternalRow> reader =
                            diff.newRead().withReadType(projection).createReader(split);
                    RecordReader<InternalRow> projected =
                            projectedDiff(current, split, previous, projection)) {
                assertThat(readValues(reader, value)).isEqualTo(expected);
                assertThat(readValues(projected, value)).isEqualTo(expected);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testMergeWithRenamedTopLevelArray(boolean diff) throws Exception {
        FileStoreTable table =
                createTable(
                        aggregationSchema(pair(), "collect")
                                .column("events", DataTypes.INT())
                                .build());
        write(table, sequencedItem(1, 10, 7));
        RowType value = elementType(table).project("v");
        RowType previous =
                DataTypes.ROW(
                        itemsProjection(table, value).getField("items"),
                        table.rowType().getField("events"));
        catalog.alterTable(
                identifier(),
                Arrays.asList(
                        SchemaChange.renameColumn("events", "count"),
                        SchemaChange.renameColumn("items", "events")),
                false);
        FileStoreTable current = getTable(identifier());
        write(current, GenericRow.of(1, new GenericArray(new Object[] {GenericRow.of(2, 20)}), 8));

        try (RecordReader<InternalRow> reader = readSnapshotOrDiff(current, previous, diff)) {
            List<Integer> values = new ArrayList<>();
            reader.forEachRemaining(
                    row -> {
                        assertThat(row.getInt(1)).isEqualTo(8);
                        InternalArray array = row.getArray(0);
                        for (int i = 0; i < array.size(); i++) {
                            values.add(array.getRow(i, 1).getInt(0));
                        }
                    });
            assertThat(values).containsExactly(10, 20);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testSavedArrayNameReusedForSequence(boolean diff) throws Exception {
        FileStoreTable table =
                createTable(
                        aggregationSchema(pair(), "collect")
                                .column("seq", DataTypes.INT())
                                .option("sequence.field", "seq")
                                .build());
        write(table, sequencedItem(1, 10, 2));
        RowType element = elementType(table).project("v");
        RowType previous = itemsProjection(table, element);
        catalog.alterTable(
                identifier(),
                Arrays.asList(
                        SchemaChange.renameColumn("items", "events"),
                        SchemaChange.renameColumn("seq", "items")),
                false);
        FileStoreTable current = getTable(identifier());
        write(current, GenericRow.of(1, new GenericArray(new Object[] {GenericRow.of(2, 20)}), 1));
        DataField events = current.rowType().getField("events");
        RowType renamed = DataTypes.ROW(events.newType(previous.getTypeAt(0)));
        for (RowType projection : Arrays.asList(renamed, previous)) {
            try (RecordReader<InternalRow> reader = readSnapshotOrDiff(current, projection, diff)) {
                assertThat(readValues(reader, element)).containsExactly(20, 10);
            }
        }
    }

    @Test
    void testSavedProjectionReusesDroppedName() throws Exception {
        FileStoreTable table =
                createTable(
                        aggregationSchema(pair(), "collect")
                                .column("a", DataTypes.INT())
                                .column("b", DataTypes.INT())
                                .build());
        RowType projection =
                DataTypes.ROW(
                        itemsProjection(table, elementType(table).project("v")).getField("items"),
                        table.rowType().getField("a"),
                        table.rowType().getField("b"));
        catalog.alterTable(
                identifier(),
                Arrays.asList(SchemaChange.dropColumn("b"), SchemaChange.renameColumn("a", "b")),
                false);
        FileStoreTable current = getTable(identifier());
        write(current, sequencedItem(1, 7, 22));
        write(current, sequencedItem(1, 8, 33));
        try (RecordReader<InternalRow> reader = readSnapshotOrDiff(current, projection, false)) {
            List<Integer> values = new ArrayList<>();
            reader.forEachRemaining(
                    row -> {
                        values.add(row.getInt(1));
                        assertThat(row.isNullAt(2)).isTrue();
                    });
            assertThat(values).containsExactly(33);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testProjectedSequenceDoesNotChangeWinner(boolean cast) throws Exception {
        FileStoreTable table =
                createTable(
                        aggregationSchema(pair(), "nested_update")
                                .option("fields.items.nested-key", "k")
                                .column("seq", pair())
                                .option("sequence.field", "seq")
                                .build());
        write(table, sequencedItem(1, 10, GenericRow.of(2, 1)));
        write(table, sequencedItem(1, 20, GenericRow.of(1, 2)));
        RowType element = elementType(table).project("v");
        DataField seq = table.rowType().getField("seq");
        DataField v = ((RowType) seq.type()).getField("v");
        RowType projection =
                DataTypes.ROW(
                        itemsProjection(table, element).getField("items"),
                        seq.newType(DataTypes.ROW(cast ? v.newType(DataTypes.FLOAT()) : v)));
        try (RecordReader<InternalRow> reader = readSnapshotOrDiff(table, projection, false)) {
            List<Integer> winners = new ArrayList<>();
            reader.forEachRemaining(
                    row -> {
                        winners.add(row.getArray(0).getRow(0, 1).getInt(0));
                        InternalRow order = row.getRow(1, 1);
                        assertThat(cast ? order.getFloat(0) : order.getInt(0)).isEqualTo(1F);
                    });
            assertThat(winners).containsExactly(10);
        }
    }

    @Test
    void testOneSidedDiffKeepsArraySequenceWhenAggregateIsRenamed() throws Exception {
        FileStoreTable table =
                createTable(
                        aggregationSchema(pair(), "collect")
                                .column("seq", DataTypes.ARRAY(pair()))
                                .option("sequence.field", "seq")
                                .build());
        DataField seq = table.rowType().getField("seq");
        RowType order = (RowType) ((ArrayType) seq.type()).getElementType();
        RowType saved =
                DataTypes.ROW(
                        table.rowType().getField("items"),
                        seq.newType(DataTypes.ARRAY(order.project("v"))));
        catalog.alterTable(identifier(), SchemaChange.renameColumn("items", "events"), false);
        FileStoreTable current = getTable(identifier());
        write(current, sequencedItem(0, 0, new GenericArray(new Object[] {GenericRow.of(0, 0)})));
        // Ordering by just seq.v would reverse the two elements.
        write(current, sequencedItem(1, 10, new GenericArray(new Object[] {GenericRow.of(2, 1)})));
        write(current, sequencedItem(1, 20, new GenericArray(new Object[] {GenericRow.of(1, 2)})));
        ReadBuilder read = diffFromFirstSnapshot(current, 3).newReadBuilder().withReadType(saved);
        try (RecordReader<InternalRow> reader =
                read.newRead().createReader(read.newScan().plan())) {
            assertThat(readValues(reader, elementType(table))).containsExactly(20, 10);
        }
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
        write(current, items(2, GenericRow.of(2, 20)));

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
        return diffFromFirstSnapshot(table, 2);
    }

    private static FileStoreTable diffFromFirstSnapshot(FileStoreTable table, long end) {
        Map<String, String> options = new HashMap<>();
        options.put("incremental-between", "1," + end);
        options.put("incremental-between-scan-mode", "diff");
        return table.copy(options);
    }

    @Test
    void testDiffWithAddedChild() throws Exception {
        FileStoreTable table = createCollectTable(pair(), true);
        write(table, items(1, GenericRow.of(1, 10)));
        write(table, items(2, GenericRow.of(2, 20)));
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
    void testReuseRenamedArrayAcrossDiffSplits() throws Exception {
        FileStoreTable table =
                createTable(aggregationSchema(pair(), "collect").option("bucket", "4").build());
        RowType value = elementType(table).project("v");
        RowType saved = itemsProjection(table, value);
        catalog.alterTable(identifier(), SchemaChange.renameColumn("items", "events"), false);
        FileStoreTable current = getTable(identifier());
        write(current, items(1, GenericRow.of(1, 10)));
        InternalRow[] rows = new InternalRow[32];
        for (int i = 0; i < rows.length; i++) {
            rows[i] = items(i + 2, GenericRow.of(2, 20));
        }
        write(current, rows);
        CountingFileIO io = new CountingFileIO();
        FileStoreTable diff =
                diffBetweenFirstTwoSnapshots(FileStoreTableFactory.create(io, current.location()));
        List<Split> splits = diff.newReadBuilder().newScan().plan().splits();
        assertThat(splits).hasSizeGreaterThan(1);
        InnerTableRead read = diff.newRead().withReadType(saved);
        List<Integer> values = new ArrayList<>();
        io.schemaOpens = 0;
        for (Split split : splits) {
            try (RecordReader<InternalRow> reader = read.createReader(split)) {
                values.addAll(readValues(reader, value));
            }
        }
        assertThat(values).hasSize(rows.length).containsOnly(20);
        assertThat(io.schemaOpens).isOne();
    }

    @ParameterizedTest
    @ValueSource(longs = {4_294_967_297L, 4_294_967_298L})
    void testWidenedElementWithOldTable(long after) throws Exception {
        FileStoreTable original = createCollectTable(pair(), true);
        write(original, items(1, GenericRow.of(7, 1)));
        FileStoreTable current = widenElementValue(DataTypes.BIGINT());
        write(current, items(1, GenericRow.of(7, after)));

        RowType requested = elementType(current).project("v");
        ReadBuilder read =
                original.newReadBuilder().withReadType(itemsProjection(current, requested));
        assertThat(readLongValues(read.newRead(), read.newScan().plan().splits()))
                .containsExactly(1L, after);

        // An intentional output cast may lose precision, but must not drop an element.
        assertThat(readValues(original, elementType(original).project("v")))
                .containsExactly(1, (int) after);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testNullAfterWideningInNestedPartialUpdate(boolean includeKey) throws Exception {
        RowType element =
                DataTypes.ROW(
                        DataTypes.FIELD(0, "k", DataTypes.INT()),
                        DataTypes.FIELD(1, "v", DataTypes.INT().notNull()));
        FileStoreTable original =
                createTable(
                        aggregationSchema(element, "nested_partial_update")
                                .option("fields.items.nested-key", "k")
                                .build());
        write(original, items(1, GenericRow.of(7, 1)));
        FileStoreTable current = widenElementValue(DataTypes.BIGINT());
        write(current, items(1, GenericRow.of(7, null)));

        RowType requested = includeKey ? elementType(current) : elementType(current).project("v");
        List<Long> values = new ArrayList<>();
        try (RecordReader<InternalRow> reader = readItems(original, requested)) {
            reader.forEachRemaining(
                    row -> {
                        InternalRow item = row.getArray(0).getRow(0, requested.getFieldCount());
                        values.add(item.getLong(includeKey ? 1 : 0));
                    });
        }
        assertThat(values).containsExactly(1L);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testPartialUpdateAfterDroppingNonNullField(boolean postpone) throws Exception {
        RowType element =
                DataTypes.ROW(
                        DataTypes.FIELD(0, "k", DataTypes.INT()),
                        DataTypes.FIELD(1, "v", DataTypes.INT().notNull()));
        Schema.Builder schema =
                aggregationSchema(element, "nested_partial_update")
                        .option("fields.items.nested-key", "k");
        if (postpone) {
            schema.option("bucket", "-2").option("postpone.merge-on-read", "true");
        }
        FileStoreTable original = createTable(schema.build());
        FileStoreTable real =
                postpone ? original.copy(Collections.singletonMap("bucket", "1")) : original;
        write(real, items(1, GenericRow.of(7, 1)));
        FileStoreTable widened = widenElementValue(DataTypes.BIGINT().notNull());
        write(widened, items(1, GenericRow.of(7, 4_294_967_297L)));
        RowType saved = DataTypes.ROW(elementType(widened).getField("v").copy(true));
        catalog.alterTable(
                identifier(),
                SchemaChange.dropColumn(new String[] {"items", "element", "v"}),
                false);
        write(getTable(identifier()), items(1, GenericRow.of(7)));

        // A missing field is a null update even if its last declaration was NOT NULL.
        for (FileStoreTable table : Arrays.asList(original, widened)) {
            List<Object> values;
            if (postpone) {
                PostponeMergeReadBuilder builder =
                        PostponeMergeReadBuilder.create(table, null)
                                .get()
                                .withReadType(itemsProjection(table, saved));
                values =
                        readRoutedValues(
                                builder.newRead(), builder, builder.plan(), DataTypes.BIGINT());
            } else {
                values = readProjectedValues(readItems(table, saved), DataTypes.BIGINT());
            }
            assertThat(values).containsExactly(4_294_967_297L);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"nested_update", "nested_partial_update"})
    void testWidenedKeyWithOldProjection(String function) throws Exception {
        FileStoreTable original =
                createTable(
                        aggregationSchema(pair(), function)
                                .option("fields.items.nested-key", "v")
                                .build());
        write(original, items(1, GenericRow.of(7, 1)));
        FileStoreTable current = widenElementValue(DataTypes.BIGINT());
        write(current, items(1, GenericRow.of(9, 4_294_967_297L)));

        // The two keys only collide after conversion to the old output type.
        RowType element = elementType(original);
        for (RowType projection :
                Arrays.asList(
                        element,
                        element.project("v", "k"),
                        element.project("k"),
                        element.project("v"))) {
            try (RecordReader<InternalRow> reader = readItems(original, projection)) {
                int key = projection.getFieldIndex("k");
                if (key < 0) {
                    assertThat(readValues(reader, projection, 0)).containsExactly(1, 1);
                } else {
                    assertThat(readValues(reader, projection, key)).containsExactlyInAnyOrder(7, 9);
                }
            }
        }
    }

    private static Stream<Arguments> widenedValues() {
        return Stream.of(
                Arguments.of(DataTypes.INT(), 1, DataTypes.DOUBLE(), 1.0d, 1.25d),
                Arguments.of(
                        DataTypes.INT(),
                        1,
                        DataTypes.STRING(),
                        BinaryString.fromString("1"),
                        BinaryString.fromString("01")),
                Arguments.of(
                        DataTypes.DECIMAL(2, 0),
                        Decimal.fromUnscaledLong(1, 2, 0),
                        DataTypes.DECIMAL(12, 0),
                        Decimal.fromUnscaledLong(1, 12, 0),
                        Decimal.fromUnscaledLong(4_294_967_297L, 12, 0)),
                Arguments.of(
                        DataTypes.TIMESTAMP(3),
                        Timestamp.fromEpochMillis(1),
                        DataTypes.TIMESTAMP(6),
                        Timestamp.fromEpochMillis(1),
                        Timestamp.fromEpochMillis(1, 1000)));
    }

    @ParameterizedTest
    @MethodSource("widenedValues")
    void testWidenedPrecisionWithOldTable(
            DataType oldType, Object before, DataType newType, Object converted, Object after)
            throws Exception {
        RowType element =
                DataTypes.ROW(
                        DataTypes.FIELD(0, "k", DataTypes.INT()), DataTypes.FIELD(1, "v", oldType));
        FileStoreTable original = createCollectTable(element, true);
        write(original, items(1, GenericRow.of(7, before)));
        FileStoreTable current = widenElementValue(newType);
        write(current, items(1, GenericRow.of(7, after)));

        assertThat(
                        readProjectedValues(
                                readItems(original, elementType(current).project("v")), newType))
                .containsExactly(converted, after);
    }

    private static List<Object> readProjectedValues(
            RecordReader<InternalRow> records, DataType type) throws Exception {
        InternalRow.FieldGetter getter = InternalRow.createFieldGetter(type, 0);
        List<Object> values = new ArrayList<>();
        try (RecordReader<InternalRow> reader = records) {
            reader.forEachRemaining(
                    row -> {
                        InternalArray array = row.getArray(0);
                        for (int i = 0; i < array.size(); i++) {
                            values.add(getter.getFieldOrNull(array.getRow(i, 1)));
                        }
                    });
        }
        return values;
    }

    @ParameterizedTest
    @ValueSource(strings = {"snapshot", "append", "overwrite"})
    void testReuseReadAcrossElementWidening(String mode) throws Exception {
        FileStoreTable original =
                createCollectTable(DataTypes.ROW(DataTypes.FIELD(0, "k", DataTypes.INT())), true);
        FileStoreTable first = addElementField("v");
        boolean overwrite = "overwrite".equals(mode);
        boolean diff = !"snapshot".equals(mode);
        // A disjoint first key leaves both appended files on the after side of DIFF.
        write(first, items("append".equals(mode) ? 0 : 1, GenericRow.of(7, 1)));
        if (overwrite) {
            overwriteRow(first, items(1, GenericRow.of(7, 0)));
        } else {
            write(first, items(1, GenericRow.of(7, 1)));
        }

        DataField value = elementType(first).getField("v").newType(DataTypes.BIGINT());
        ReadBuilder builder =
                original.newReadBuilder()
                        .withReadType(itemsProjection(first, DataTypes.ROW(value)));
        TableRead reader = builder.newRead();
        ReadBuilder initialScan =
                diff ? diffBetweenFirstTwoSnapshots(first).newReadBuilder() : builder;
        List<Split> initial = initialScan.newScan().plan().splits();
        assertThat(readLongValues(reader, initial)).containsExactly(overwrite ? 0L : 1L);

        FileStoreTable widened = widenElementValue(DataTypes.BIGINT());
        long after = 4_294_967_297L;
        GenericRow row = items(1, GenericRow.of(7, after));
        if (overwrite) {
            overwriteRow(widened, row);
        } else {
            write(widened, row);
        }
        ReadBuilder scan = diff ? diffFromFirstSnapshot(widened, 3).newReadBuilder() : builder;
        List<Split> splits = scan.newScan().plan().splits();
        Long[] expected = overwrite ? new Long[] {after} : new Long[] {1L, after};
        assertThat(readLongValues(reader, splits)).containsExactly(expected);
        assertThat(readLongValues(builder.newRead(), splits)).containsExactly(expected);
        assertThat(readLongValues(reader, initial)).containsExactly(overwrite ? 0L : 1L);
    }

    private FileStoreTable widenElementValue(DataType type) throws Exception {
        catalog.alterTable(
                identifier(),
                SchemaChange.updateColumnType(new String[] {"items", "element", "v"}, type, false),
                false);
        return getTable(identifier());
    }

    private static List<Long> readLongValues(TableRead read, List<Split> splits) throws Exception {
        List<Long> values = new ArrayList<>();
        try (RecordReader<InternalRow> reader = read.createReader(splits)) {
            reader.forEachRemaining(
                    row -> {
                        InternalArray array = row.getArray(0);
                        for (int i = 0; i < array.size(); i++) {
                            values.add(array.getRow(i, 1).getLong(0));
                        }
                    });
        }
        return values;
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

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testCollectSavedMapValue(boolean diff) throws Exception {
        FileStoreTable table = createCollectTable(DataTypes.MAP(DataTypes.INT(), pair()), true);
        if (diff) {
            // A disjoint first snapshot leaves both versions of key 1 on the after side.
            write(table, items(0, mapItem(0, GenericRow.of(0, 0))));
        }
        write(table, items(1, mapItem(1, GenericRow.of(1, 10))));
        DataType saved = ((ArrayType) table.rowType().getField("items").type()).getElementType();
        catalog.alterTable(
                identifier(),
                SchemaChange.dropColumn(new String[] {"items", "element", "value", "v"}),
                false);
        FileStoreTable current = getTable(identifier());
        write(current, items(1, mapItem(2, GenericRow.of(2))));
        List<Integer> values = new ArrayList<>();
        RowType projection = itemsProjection(table, saved);
        try (RecordReader<InternalRow> reader =
                diff
                        ? savedDiff(diffFromFirstSnapshot(current, 3), projection)
                        : readItems(current, saved)) {
            reader.forEachRemaining(
                    row -> {
                        InternalArray array = row.getArray(0);
                        for (int i = 0; i < array.size(); i++) {
                            InternalRow value = array.getMap(i).valueArray().getRow(0, 2);
                            values.add(value.isNullAt(1) ? null : value.getInt(1));
                        }
                    });
        }
        assertThat(values).containsExactly(10, null);
    }

    @ParameterizedTest
    @CsvSource({"1, 10", "1, 20", "2, 10"})
    void testDiffPreservesDroppedTopLevelField(int secondId, int value) throws Exception {
        FileStoreTable table =
                createTable(
                        aggregationSchema(pair(), "collect")
                                .column("metric", DataTypes.INT())
                                .build());
        overwriteRow(table, sequencedItem(1, 10, 1));
        if (secondId == 1) {
            // Only metric changes when the projected array still contains 10.
            overwriteRow(table, sequencedItem(1, value, 2));
        } else {
            // A disjoint insert has no before file.
            write(table, sequencedItem(secondId, value, 2));
        }

        RowType saved =
                DataTypes.ROW(
                        itemsProjection(table, elementType(table).project("v")).getField("items"),
                        table.rowType().getField("metric"));
        catalog.alterTable(identifier(), SchemaChange.dropColumn("metric"), false);
        FileStoreTable diff = diffBetweenFirstTwoSnapshots(getTable(identifier()));
        ReadBuilder read = diff.newReadBuilder().withReadType(saved);
        List<Integer> values = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                read.newRead().createReader(read.newScan().plan())) {
            reader.forEachRemaining(
                    row -> {
                        values.add(row.getArray(0).getRow(0, 1).getInt(0));
                        values.add(row.isNullAt(1) ? null : row.getInt(1));
                    });
        }
        assertThat(values).containsExactly(value, 2);
    }

    @Test
    void testDiffComparesDroppedMapBeforeKeySelection() throws Exception {
        FileStoreTable table =
                createTable(
                        aggregationSchema(pair(), "collect")
                                .column(
                                        "metrics",
                                        DataTypes.MAP(
                                                DataTypes.STRING().notNull(), DataTypes.BIGINT()))
                                .option("fields.metrics.map.storage-layout", "shared-shredding")
                                .build());
        Map<BinaryString, Long> metrics = new HashMap<>();
        metrics.put(BinaryString.fromString("visible"), 5L);
        overwriteRow(table, sequencedItem(1, 7, new GenericMap(metrics)));
        // The only change is outside the selected keys.
        metrics.put(BinaryString.fromString("hidden"), 20L);
        overwriteRow(table, sequencedItem(1, 7, new GenericMap(metrics)));
        RowType saved =
                DataTypes.ROW(
                        MapSelectedKeysMetadataUtils.withSelectedKeys(
                                table.rowType().getField("metrics"),
                                DataTypes.ROW(
                                        DataTypes.FIELD(0, "0", DataTypes.BIGINT()),
                                        DataTypes.FIELD(1, "1", DataTypes.BIGINT())),
                                Arrays.asList("missing", "visible")),
                        itemsProjection(table, elementType(table).project("v")).getField("items"));
        catalog.alterTable(
                identifier(),
                Arrays.asList(
                        SchemaChange.removeOption("fields.metrics.map.storage-layout"),
                        SchemaChange.dropColumn("metrics")),
                false);
        ReadBuilder read =
                diffBetweenFirstTwoSnapshots(getTable(identifier()))
                        .newReadBuilder()
                        .withReadType(saved);
        assertSelectedMapKeys(read.newRead().createReader(read.newScan().plan()), false, false);
    }

    @Test
    void testDiffExtractsDroppedVariantOnlyOnOutput() throws Exception {
        FileStoreTable table =
                createTable(
                        aggregationSchema(pair(), "collect")
                                .column("doc", DataTypes.VARIANT())
                                .build());
        overwriteRow(table, sequencedItem(1, 10, GenericVariant.fromJson("{\"x\":\"bad\"}")));
        overwriteRow(table, sequencedItem(1, 10, GenericVariant.fromJson("{\"x\":5}")));
        RowType saved =
                DataTypes.ROW(
                        itemsProjection(table, elementType(table).project("v")).getField("items"),
                        table.rowType().getField("doc").newType(strictVariantPath()));
        catalog.alterTable(identifier(), SchemaChange.dropColumn("doc"), false);
        ReadBuilder read =
                diffBetweenFirstTwoSnapshots(getTable(identifier()))
                        .newReadBuilder()
                        .withReadType(saved);
        List<Integer> values = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                read.newRead().createReader(read.newScan().plan())) {
            reader.forEachRemaining(row -> values.add(row.getRow(1, 1).getInt(0)));
        }
        assertThat(values).containsExactly(5);
    }

    @ParameterizedTest
    @ValueSource(longs = {4_294_967_297L, 4_294_967_298L})
    void testDiffUsesWidenedTypeForDroppedAlias(long after) throws Exception {
        FileStoreTable table =
                createTable(
                        aggregationSchema(pair(), "collect")
                                .column("metric", DataTypes.INT())
                                .build());
        DataField items = itemsProjection(table, elementType(table).project("v")).getField("items");
        DataField metric = table.rowType().getField("metric").newType(DataTypes.BIGINT());
        catalog.alterTable(identifier(), SchemaChange.renameColumn("metric", "amount"), false);
        catalog.alterTable(
                identifier(), SchemaChange.updateColumnType("amount", DataTypes.BIGINT()), false);
        FileStoreTable widened = getTable(identifier());
        overwriteRow(widened, sequencedItem(1, 10, 1L));
        overwriteRow(widened, sequencedItem(1, 10, after));
        catalog.alterTable(identifier(), SchemaChange.dropColumn("amount"), false);

        FileStoreTable diff = diffBetweenFirstTwoSnapshots(getTable(identifier()));
        for (DataField field : Arrays.asList(metric, metric.newName("amount"))) {
            ReadBuilder read = diff.newReadBuilder().withReadType(DataTypes.ROW(items, field));
            List<Long> values = new ArrayList<>();
            try (RecordReader<InternalRow> reader =
                    read.newRead().createReader(read.newScan().plan())) {
                reader.forEachRemaining(row -> values.add(row.getLong(1)));
            }
            assertThat(values).as(field.name()).containsExactly(after);
        }
    }

    @ParameterizedTest
    @CsvSource({"1, 10, false", "1, 20, false", "2, 10, false", "1, 10, true", "2, 10, true"})
    void testDiffPreservesDroppedSiblingRowChild(int secondId, int value, boolean inMap)
            throws Exception {
        DataType type = inMap ? DataTypes.MAP(DataTypes.INT(), pair()) : pair();
        FileStoreTable table =
                createTable(aggregationSchema(pair(), "collect").column("metric", type).build());
        GenericRow before = GenericRow.of(99, 1);
        GenericRow after = GenericRow.of(99, 2);
        overwriteRow(table, sequencedItem(1, 10, inMap ? mapItem(1, before) : before));
        GenericRow second = sequencedItem(secondId, value, inMap ? mapItem(1, after) : after);
        if (secondId == 1) {
            overwriteRow(table, second);
        } else {
            write(table, second);
        }
        RowType saved =
                DataTypes.ROW(
                        itemsProjection(table, elementType(table).project("v")).getField("items"),
                        table.rowType().getField("metric"));
        String[] path =
                inMap ? new String[] {"metric", "value", "v"} : new String[] {"metric", "v"};
        catalog.alterTable(identifier(), SchemaChange.dropColumn(path), false);

        FileStoreTable diff = diffBetweenFirstTwoSnapshots(getTable(identifier()));
        ReadBuilder read = diff.newReadBuilder().withReadType(saved);
        List<Integer> values = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                read.newRead().createReader(read.newScan().plan())) {
            reader.forEachRemaining(
                    row -> {
                        values.add(row.getArray(0).getRow(0, 1).getInt(0));
                        InternalRow metric =
                                inMap ? row.getMap(1).valueArray().getRow(0, 2) : row.getRow(1, 2);
                        values.add(metric.isNullAt(1) ? null : metric.getInt(1));
                    });
        }
        assertThat(values).containsExactly(value, 2);
    }

    @Test
    void testDiffPreservesChildDroppedBeforeRenamedParent() throws Exception {
        FileStoreTable table =
                createTable(aggregationSchema(pair(), "collect").column("metric", pair()).build());
        overwriteRow(table, sequencedItem(1, 10, GenericRow.of(7, 1)));
        overwriteRow(table, sequencedItem(1, 10, GenericRow.of(7, 2)));
        RowType saved =
                DataTypes.ROW(
                        itemsProjection(table, elementType(table).project("v")).getField("items"),
                        table.rowType().getField("metric"));
        catalog.alterTable(identifier(), SchemaChange.renameColumn("metric", "amount"), false);
        catalog.alterTable(
                identifier(), SchemaChange.dropColumn(new String[] {"amount", "v"}), false);
        catalog.alterTable(identifier(), SchemaChange.dropColumn("amount"), false);

        FileStoreTable diff = diffBetweenFirstTwoSnapshots(getTable(identifier()));
        ReadBuilder read = diff.newReadBuilder().withReadType(saved);
        List<Integer> values = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                read.newRead().createReader(read.newScan().plan())) {
            reader.forEachRemaining(row -> values.add(row.getRow(1, 2).getInt(1)));
        }
        assertThat(values).containsExactly(2);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testCompareDroppedElementRowBeforeProjection(boolean diff) throws Exception {
        FileStoreTable table =
                createCollectTable(
                        DataTypes.ROW(
                                DataTypes.FIELD(0, "tag", DataTypes.INT()),
                                DataTypes.FIELD(1, "payload", pair())),
                        true);
        DataField payload = elementType(table).getField("payload");
        RowType saved = DataTypes.ROW(payload.newType(((RowType) payload.type()).project("v")));
        write(table, items(1, GenericRow.of(1, GenericRow.of(1, 5))));
        GenericRow second = items(1, GenericRow.of(1, GenericRow.of(2, 5)));
        if (diff) {
            overwriteRow(table, second);
        } else {
            write(table, second);
        }
        catalog.alterTable(
                identifier(),
                SchemaChange.dropColumn(new String[] {"items", "element", "payload"}),
                false);

        FileStoreTable current = getTable(identifier());
        List<Integer> values = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                readItems(diff ? diffBetweenFirstTwoSnapshots(current) : current, saved)) {
            reader.forEachRemaining(
                    row -> {
                        InternalArray array = row.getArray(0);
                        for (int i = 0; i < array.size(); i++) {
                            values.add(array.getRow(i, 1).getRow(0, 1).getInt(0));
                        }
                    });
        }
        assertThat(values).containsExactlyElementsOf(Collections.nCopies(diff ? 1 : 2, 5));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testCompareDroppedElementFieldBeforeCast(boolean diff) throws Exception {
        FileStoreTable table = createCollectTable(pair(), true);
        RowType saved = DataTypes.ROW(elementType(table).getField("v").newType(DataTypes.FLOAT()));
        // Only the stored integers differ. Both round to the same FLOAT on output.
        write(table, items(1, GenericRow.of(1, 16_777_216)));
        GenericRow second = items(1, GenericRow.of(1, 16_777_217));
        if (diff) {
            overwriteRow(table, second);
        } else {
            write(table, second);
        }
        catalog.alterTable(
                identifier(),
                SchemaChange.dropColumn(new String[] {"items", "element", "v"}),
                false);

        FileStoreTable current = getTable(identifier());
        List<Float> values = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                readItems(diff ? diffBetweenFirstTwoSnapshots(current) : current, saved)) {
            reader.forEachRemaining(
                    row -> {
                        InternalArray array = row.getArray(0);
                        for (int i = 0; i < array.size(); i++) {
                            values.add(array.getRow(i, 1).getFloat(0));
                        }
                    });
        }
        assertThat(values)
                .containsExactlyElementsOf(Collections.nCopies(diff ? 1 : 2, 16_777_216F));
    }

    @Test
    void testDiffComparesSavedArrayChild() throws Exception {
        FileStoreTable table = createCollectTable(pair(), true);
        RowType saved = elementType(table);
        write(table, items(1, GenericRow.of(1, 10)));
        overwriteRow(table, items(1, GenericRow.of(1, 20)));
        // The only change is in a field that still exists in both files.
        catalog.alterTable(
                identifier(),
                SchemaChange.dropColumn(new String[] {"items", "element", "v"}),
                false);
        FileStoreTable diff = diffBetweenFirstTwoSnapshots(getTable(identifier()));
        try (RecordReader<InternalRow> reader = savedDiff(diff, itemsProjection(table, saved))) {
            assertThat(readValues(reader, saved)).containsExactly(20);
        }
    }

    private static RecordReader<InternalRow> savedDiff(FileStoreTable diff, RowType projection)
            throws Exception {
        Split split = diff.newReadBuilder().newScan().plan().splits().get(0);
        return projectedDiff(diff, split, projection, projection);
    }

    @ParameterizedTest
    @CsvSource({"false, false", "true, false", "false, true", "true, true"})
    void testDiffWithNullableCollectionKey(boolean multiset, boolean overwrite) throws Exception {
        DataType key = pair().notNull();
        FileStoreTable table =
                createCollectTable(
                        multiset ? DataTypes.MULTISET(key) : DataTypes.MAP(key, DataTypes.INT()),
                        true);
        write(table, items(1, new GenericMap(Collections.singletonMap(GenericRow.of(1, 10), 1))));
        GenericRow second =
                items(2, new GenericMap(Collections.singletonMap(GenericRow.of(2, 20), 3)));
        if (overwrite) {
            overwriteRow(table, second);
        } else {
            write(table, second);
        }
        DataType collection =
                ((ArrayType) table.rowType().getField("items").type()).getElementType();
        RowType element =
                (RowType)
                        (multiset
                                ? ((MultisetType) collection).getElementType()
                                : ((MapType) collection).getKeyType());
        DataType value = element.project("v").nullable();
        DataType projected =
                multiset ? DataTypes.MULTISET(value) : DataTypes.MAP(value, DataTypes.INT());
        try (RecordReader<InternalRow> reader =
                readItems(diffBetweenFirstTwoSnapshots(table), projected)) {
            List<Integer> values = new ArrayList<>();
            reader.forEachRemaining(
                    row -> {
                        InternalMap result = row.getArray(0).getMap(0);
                        assertThat(result.valueArray().getInt(0)).isEqualTo(3);
                        values.add(result.keyArray().getRow(0, 1).getInt(0));
                    });
            assertThat(values).containsExactly(20);
        }
    }

    @ParameterizedTest
    @CsvSource({"avro, false", "parquet, true", "orc, true", "avro, true"})
    void testOneSidedDiffWithNestedCollectionKeys(String format, boolean multiset)
            throws Exception {
        DataType collection =
                multiset ? DataTypes.MULTISET(pair()) : DataTypes.MAP(pair(), DataTypes.INT());
        RowType element = DataTypes.ROW(DataTypes.FIELD(0, "m", collection));
        FileStoreTable table =
                createTable(
                        aggregationSchema(element, "collect")
                                .option("file.format", format)
                                .option("fields.items.distinct", "true")
                                .build());
        write(
                table,
                items(
                        1,
                        GenericRow.of(
                                new GenericMap(
                                        Collections.singletonMap(GenericRow.of(1, 10), 1)))));
        // Projecting the keys during decoding would collapse two entries into one.
        Map<InternalRow, Integer> entries = new HashMap<>();
        entries.put(GenericRow.of(2, 20), 3);
        entries.put(GenericRow.of(3, 20), 1);
        write(table, items(2, GenericRow.of(new GenericMap(entries))));
        DataField m = elementType(table).getField("m");
        RowType key =
                (RowType)
                        (multiset
                                ? ((MultisetType) m.type()).getElementType()
                                : ((MapType) m.type()).getKeyType());
        RowType value = key.project("v");
        DataType requested =
                multiset ? DataTypes.MULTISET(value) : DataTypes.MAP(value, DataTypes.INT());
        List<Integer> counts = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                readItems(
                        diffBetweenFirstTwoSnapshots(table), DataTypes.ROW(m.newType(requested)))) {
            reader.forEachRemaining(
                    row -> {
                        InternalMap result = row.getArray(0).getRow(0, 1).getMap(0);
                        for (int i = 0; i < result.size(); i++) {
                            assertThat(result.keyArray().getRow(i, 1).getInt(0)).isEqualTo(20);
                            counts.add(result.valueArray().getInt(i));
                        }
                    });
        }
        assertThat(counts).containsExactlyInAnyOrder(3, 1);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testOneSidedDiffPrunesUnrequestedColumns(boolean nested) throws Exception {
        MapType map = DataTypes.MAP(DataTypes.INT(), pair());
        DataType element =
                nested
                        ? DataTypes.ROW(
                                DataTypes.FIELD(0, "m", map),
                                DataTypes.FIELD(1, "payload", DataTypes.BYTES()))
                        : map;
        FileStoreTable table =
                createTable(
                        aggregationSchema(element, "collect")
                                .column("payload", DataTypes.BYTES())
                                .option("fields.items.distinct", "false")
                                .build());
        GenericMap entry = mapItem(1, GenericRow.of(2, 9));
        byte[] payload = new byte[128 * 1024];
        new Random(42).nextBytes(payload);
        GenericArray items =
                new GenericArray(new Object[] {nested ? GenericRow.of(entry, payload) : entry});
        write(table, GenericRow.of(1, items, new byte[0]));
        write(table, GenericRow.of(2, items, payload));
        CountingFileIO io = new CountingFileIO();
        FileStoreTable diff =
                diffBetweenFirstTwoSnapshots(FileStoreTableFactory.create(io, table.location()));
        DataType stored = ((ArrayType) table.rowType().getField("items").type()).getElementType();
        DataType requested;
        if (nested) {
            requested = ((RowType) stored).project("m");
        } else {
            MapType original = (MapType) stored;
            requested =
                    original.newKeyValueType(
                            original.getKeyType(),
                            ((RowType) original.getValueType()).project("v"));
        }
        List<Integer> values = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                savedDiff(diff, itemsProjection(table, requested))) {
            reader.forEachRemaining(
                    row -> {
                        InternalArray array = row.getArray(0);
                        InternalMap result =
                                nested ? array.getRow(0, 1).getMap(0) : array.getMap(0);
                        values.add(
                                result.valueArray()
                                        .getRow(0, nested ? 2 : 1)
                                        .getInt(nested ? 1 : 0));
                    });
        }
        assertThat(values).containsExactly(9);
        assertThat(io.bytes).isBetween(1L, 32L * 1024);
    }

    @Test
    void testRejectMapKeyCastAfterCollect() throws Exception {
        FileStoreTable table =
                createCollectTable(DataTypes.MAP(DataTypes.INT(), DataTypes.INT()), true);
        write(table, items(1, new GenericMap(Collections.singletonMap(37, 10))));
        write(table, items(1, new GenericMap(Collections.singletonMap(38, 20))));
        DataType requested = DataTypes.MAP(DataTypes.FLOAT(), DataTypes.INT());
        assertThatThrownBy(
                        () -> {
                            try (RecordReader<InternalRow> reader = readItems(table, requested)) {
                                reader.forEachRemaining(
                                        row -> row.getArray(0).getMap(0).keyArray().getFloat(0));
                            }
                        })
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("different key types");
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

        assertThat(readNumbers(table, singleSplit(table), DataTypes.BIGINT()))
                .containsExactly(1L, 2L, 3L);
    }

    @ParameterizedTest
    @CsvSource({"false, 1", "false, 2", "true, 1"})
    void testDiffWithElementCast(boolean overwrite, int secondId) throws Exception {
        FileStoreTable table = createCollectTable(DataTypes.INT(), false);
        write(table, items(1, 1, 2));
        if (overwrite) {
            overwriteRow(table, items(1, 3));
        } else {
            write(table, items(secondId, 3));
        }
        FileStoreTable diff = diffBetweenFirstTwoSnapshots(table);
        IncrementalSplit split =
                (IncrementalSplit) diff.newReadBuilder().newScan().plan().splits().get(0);
        List<Long> expected = readNumbers(diff, split, DataTypes.INT());
        assertThat(expected)
                .containsExactly(
                        split.afterFiles().size() == 2 ? new Long[] {1L, 2L, 3L} : new Long[] {3L});
        assertThat(readNumbers(diff, split, DataTypes.BIGINT())).isEqualTo(expected);
    }

    @ParameterizedTest
    @CsvSource({
        "collect, false",
        "collect, true",
        "nested_update, false",
        "nested_partial_update, false"
    })
    void testAggregateBeforeCastingElements(String function, boolean diff) throws Exception {
        FileStoreTable table =
                "collect".equals(function)
                        ? createCollectTable(pair(), true)
                        : createTable(
                                aggregationSchema(pair(), function)
                                        .option("fields.items.nested-key", "v")
                                        .build());
        // Both integers round to the same FLOAT but must remain distinct during the merge.
        write(table, items(1, GenericRow.of(1, 16_777_216)));
        write(table, items(1, GenericRow.of(1, 16_777_217)));
        RowType element =
                DataTypes.ROW(elementType(table).getField("v").newType(DataTypes.FLOAT()));
        RowType projection = itemsProjection(table, element);
        List<Float> values = new ArrayList<>();
        try (RecordReader<InternalRow> reader = readSnapshotOrDiff(table, projection, diff)) {
            reader.forEachRemaining(
                    row -> {
                        InternalArray array = row.getArray(0);
                        for (int i = 0; i < array.size(); i++) {
                            values.add(array.getRow(i, 1).getFloat(0));
                        }
                    });
        }
        assertThat(values).containsExactly(16_777_216F, 16_777_216F);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testNestedPartialUpdateBeforeCasting(boolean diff) throws Exception {
        FileStoreTable table =
                createTable(
                        aggregationSchema(pair(), "nested_partial_update")
                                .option("fields.items.nested-key", "k")
                                .build());
        write(table, items(1, GenericRow.of(1, 10)));
        write(table, items(1, GenericRow.of(1, 100)));
        RowType element = elementType(table);
        assertThat(readValues(table, element)).containsExactly(100);

        // 100 overflows DECIMAL(2, 0). Converting before the update would retain 10.
        RowType requested = DataTypes.ROW(element.getField("v").newType(DataTypes.DECIMAL(2, 0)));
        List<Boolean> nulls = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                readSnapshotOrDiff(table, itemsProjection(table, requested), diff)) {
            reader.forEachRemaining(row -> nulls.add(row.getArray(0).getRow(0, 1).isNullAt(0)));
        }
        assertThat(nulls).containsExactly(true);
    }

    private static RecordReader<InternalRow> readSnapshotOrDiff(
            FileStoreTable table, RowType projection, boolean diff) throws Exception {
        DataSplit split = singleSplit(table);
        if (!diff) {
            return table.newRead().withReadType(projection).createReader(split);
        }
        IncrementalSplit afterOnly =
                new IncrementalSplit(
                        split.snapshotId(),
                        split.partition(),
                        split.bucket(),
                        1,
                        Collections.emptyList(),
                        null,
                        split.dataFiles(),
                        null,
                        false);
        return projectedDiff(table, afterOnly, projection, projection);
    }

    @Test
    void testDiffComparesBeforeCastingElements() throws Exception {
        FileStoreTable table = createCollectTable(DataTypes.INT(), false);
        // These distinct integers have the same FLOAT representation.
        write(table, items(1, 16_777_216));
        overwriteRow(table, items(1, 16_777_217));
        FileStoreTable diff = diffBetweenFirstTwoSnapshots(table);
        Split split = diff.newReadBuilder().newScan().plan().splits().get(0);
        RowType projection = itemsProjection(table, DataTypes.FLOAT());
        List<Float> values = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                projectedDiff(diff, split, projection, projection)) {
            reader.forEachRemaining(row -> values.add(row.getArray(0).getFloat(0)));
        }
        assertThat(values).containsExactly(16_777_216F);
    }

    private static List<Long> readNumbers(FileStoreTable table, Split split, DataType element)
            throws Exception {
        List<Long> values = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                table.newRead().withReadType(itemsProjection(table, element)).createReader(split)) {
            reader.forEachRemaining(
                    row -> {
                        InternalArray array = row.getArray(0);
                        for (int i = 0; i < array.size(); i++) {
                            values.add(
                                    element.equals(DataTypes.INT())
                                            ? array.getInt(i)
                                            : array.getLong(i));
                        }
                    });
        }
        return values;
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
        FileStoreTable table = createTable("collect", 1);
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

    private static Stream<Arguments> postponeWidenedValues() {
        return Stream.concat(
                Stream.of(
                        Arguments.of(DataTypes.INT(), 1, DataTypes.BIGINT(), 1L, 4_294_967_297L),
                        Arguments.of(DataTypes.INT(), 1, DataTypes.FLOAT(), 1.0f, 1.25f),
                        Arguments.of(
                                DataTypes.FLOAT(), 1.0f, DataTypes.DOUBLE(), 1.0d, 1.00000001d),
                        Arguments.of(
                                DataTypes.INT(),
                                1,
                                DataTypes.DECIMAL(12, 2),
                                Decimal.fromUnscaledLong(100, 12, 2),
                                Decimal.fromUnscaledLong(125, 12, 2))),
                widenedValues());
    }

    @ParameterizedTest
    @MethodSource("postponeWidenedValues")
    void testPostponeWidenedElementWithOldTable(
            DataType oldType, Object before, DataType newType, Object converted, Object after)
            throws Exception {
        RowType element =
                DataTypes.ROW(
                        DataTypes.FIELD(0, "k", DataTypes.INT()), DataTypes.FIELD(1, "v", oldType));
        FileStoreTable original =
                createTable(
                        aggregationSchema(element, "collect")
                                .option("fields.items.distinct", "true")
                                .option("bucket", "-2")
                                .option("postpone.merge-on-read", "true")
                                .build());
        FileStoreTable real = original.copy(Collections.singletonMap("bucket", "1"));
        write(real, items(1, GenericRow.of(7, before)));
        FileStoreTable current = widenElementValue(newType);
        write(current, items(1, GenericRow.of(7, after)));

        RowType projection = itemsProjection(current, elementType(current).project("v"));
        PostponeMergeReadBuilder scan = PostponeMergeReadBuilder.create(original, null).get();
        for (PostponeMergeReadBuilder builder :
                Arrays.asList(scan, PostponeMergeReadBuilder.createForSplits(original))) {
            builder.withReadType(projection);
            // The input task can receive the builder before the driver plans the read.
            PostponeMergeRead input = InstantiationUtil.clone(builder).newRead();
            PostponeMergePlan plan = scan.plan();
            if (builder != scan) {
                plan = builder.plan(plan.realSplits(), plan.postponeSplits(), plan.bucketRouter());
            }
            assertThat(readRoutedValues(input, builder, plan, newType))
                    .containsExactly(converted, after);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testPostponeWidenedFieldDroppedBeforeBinding(boolean supplied) throws Exception {
        FileStoreTable original =
                createTable(
                        aggregationSchema(pair(), "collect")
                                .option("fields.items.distinct", "true")
                                .option("bucket", "-2")
                                .option("postpone.merge-on-read", "true")
                                .build());
        FileStoreTable real = original.copy(Collections.singletonMap("bucket", "1"));
        write(real, items(1, GenericRow.of(7, 1)));
        FileStoreTable current = widenElementValue(DataTypes.BIGINT());
        write(current, items(1, GenericRow.of(7, 4_294_967_297L)));
        RowType saved = itemsProjection(current, elementType(current).project("v"));
        PostponeMergePlan files = PostponeMergeReadBuilder.create(current, null).get().plan();

        catalog.alterTable(
                identifier(),
                SchemaChange.dropColumn(new String[] {"items", "element", "v"}),
                false);
        if (!supplied) {
            write(getTable(identifier()), items(1, GenericRow.of(8)));
        }
        PostponeMergeReadBuilder builder =
                (supplied
                                ? PostponeMergeReadBuilder.createForSplits(original)
                                : PostponeMergeReadBuilder.create(original, null).get())
                        .withReadType(saved);
        PostponeMergeRead input = InstantiationUtil.clone(builder).newRead();
        PostponeMergePlan plan =
                supplied
                        ? builder.plan(
                                files.realSplits(), files.postponeSplits(), files.bucketRouter())
                        : builder.plan();
        List<Object> values = readRoutedValues(input, builder, plan, DataTypes.BIGINT());
        if (supplied) {
            assertThat(values).containsExactly(1L, 4_294_967_297L);
        } else {
            assertThat(values).containsExactlyInAnyOrder(1L, 4_294_967_297L, null);
        }
    }

    @Test
    void testExternalSplitsKeepAggregateInputUntilProjectionChanges() throws Exception {
        FileStoreTable original =
                createTable(
                        aggregationSchema(pair(), "collect")
                                .option("fields.items.distinct", "true")
                                .option("bucket", "-2")
                                .option("postpone.merge-on-read", "true")
                                .build());
        FileStoreTable real = original.copy(Collections.singletonMap("bucket", "1"));
        write(real, items(1, GenericRow.of(7, 16_777_216)));
        write(original, items(1, GenericRow.of(7, 16_777_217)));
        PostponeMergePlan first = PostponeMergeReadBuilder.create(original, null).get().plan();
        RowType projection =
                itemsProjection(
                        original,
                        DataTypes.ROW(
                                elementType(original).getField("v").newType(DataTypes.FLOAT())));
        PostponeMergeReadBuilder builder =
                PostponeMergeReadBuilder.createForSplits(original).withReadType(projection);
        PostponeMergeReadBuilder task = InstantiationUtil.clone(builder);
        PostponeMergeRead early = builder.newRead();

        // The driver and a serialized task must still agree on the first batch of files.
        FileStoreTable current = widenElementValue(DataTypes.FLOAT());
        write(current, items(1, GenericRow.of(7, 1.25f)));
        PostponeMergePlan saved =
                builder.plan(first.realSplits(), first.postponeSplits(), first.bucketRouter());
        assertThat(readRoutedValues(early, task, saved, DataTypes.FLOAT()))
                .containsExactly(16_777_216f, 16_777_216f);
        assertThat(readRoutedValues(task.newRead(), builder, saved, DataTypes.FLOAT()))
                .containsExactly(16_777_216f, 16_777_216f);

        PostponeMergeReadBuilder historical =
                PostponeMergeReadBuilder.createForSplits(
                                atSnapshot(original, first.realSplits().get(0).snapshotId()))
                        .withReadType(projection);
        assertThat(readRoutedValues(historical.newRead(), historical, saved, DataTypes.FLOAT()))
                .containsExactly(16_777_216f, 16_777_216f);

        // Setting even the same projection again binds it to the new declaration.
        builder.withReadType(projection);
        PostponeMergePlan next = PostponeMergeReadBuilder.create(current, null).get().plan();
        PostponeMergePlan rebound =
                builder.plan(next.realSplits(), next.postponeSplits(), next.bucketRouter());
        assertThat(
                        readRoutedValues(
                                InstantiationUtil.clone(builder).newRead(),
                                builder,
                                rebound,
                                DataTypes.FLOAT()))
                .containsExactlyInAnyOrder(16_777_216f, 1.25f);
        builder.withReadType(original.rowType().project("id"));
        assertThat(
                        builder.plan(
                                        first.realSplits(),
                                        first.postponeSplits(),
                                        first.bucketRouter())
                                .mergeReadType())
                .isEqualTo(original.rowType().project("id"));
    }

    private List<Object> readRoutedValues(
            PostponeMergeRead input,
            PostponeMergeReadBuilder builder,
            PostponeMergePlan plan,
            DataType type)
            throws Exception {
        assertThat(plan.realSplits()).hasSize(1);
        List<ReaderSupplier<KeyValue>> readers = new ArrayList<>();
        for (DataSplit split : plan.postponeSplits()) {
            readers.add(() -> input.createPostponeReader(split));
        }
        InternalRowSerializer serializer = new InternalRowSerializer(plan.mergeReadType());
        PostponeMergeRead output = builder.newRead().withIOManager(ioManager);
        RecordReader<KeyValue> routed =
                ConcatRecordReader.create(readers)
                        .transform(
                                kv -> kv.replaceValue(serializer.toBinaryRow(kv.value()).copy()));
        return readProjectedValues(
                output.createBucketMergeReader(plan.realSplits().get(0), routed), type);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testPostponeKeepsNumericSequenceBeforeStringCast(boolean nested) throws Exception {
        DataType sequence =
                nested ? DataTypes.ROW(DataTypes.FIELD(2, "n", DataTypes.INT())) : DataTypes.INT();
        RowType element =
                DataTypes.ROW(
                        DataTypes.FIELD(0, "k", DataTypes.INT()),
                        DataTypes.FIELD(1, "v", sequence));
        FileStoreTable table =
                createTable(
                        aggregationSchema(element, "nested_update")
                                .option("fields.items.nested-key", "k")
                                .option("fields.items.nested-sequence-field", "v")
                                .option("bucket", "-2")
                                .option("postpone.merge-on-read", "true")
                                .build());
        FileStoreTable real = table.copy(Collections.singletonMap("bucket", "1"));
        write(real, items(1, GenericRow.of(7, nested ? GenericRow.of(2) : 2)));
        write(table, items(1, GenericRow.of(7, nested ? GenericRow.of(10) : 10)));
        DataField v = elementType(table).getField("v");
        DataType requested =
                nested
                        ? DataTypes.ROW(
                                ((RowType) v.type()).getField("n").newType(DataTypes.STRING()))
                        : DataTypes.STRING();
        RowType value = DataTypes.ROW(v.newType(requested));
        PostponeMergePlan plan = PostponeMergeReadBuilder.create(table, null).get().plan();
        PostponeMergeRead read =
                PostponeMergeReadBuilder.createForSplits(table)
                        .withReadType(itemsProjection(table, value))
                        .newRead()
                        .withIOManager(ioManager);
        RecordReader<KeyValue> routed = read.createPostponeReader(plan.postponeSplits().get(0));
        try (RecordReader<InternalRow> records =
                read.createBucketMergeReader(plan.realSplits().get(0), routed)) {
            List<String> values = new ArrayList<>();
            records.forEachRemaining(
                    row -> {
                        InternalRow item = row.getArray(0).getRow(0, 1);
                        values.add((nested ? item.getRow(0, 1) : item).getString(0).toString());
                    });
            assertThat(values).containsExactly("10");
        }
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

    @Test
    void testChainReadsBranchSchemaForAggregates() throws Exception {
        FileStoreTable main = createCollectTable(pair(), true);
        main.createBranch("delta");
        Identifier delta =
                new Identifier(
                        identifier().getDatabaseName(), identifier().getTableName(), "delta");
        // Identical definitions can have different schema IDs on independent branches.
        catalog.alterTable(delta, SchemaChange.setOption("test.option", "changed"), false);
        catalog.alterTable(delta, SchemaChange.removeOption("test.option"), false);
        FileStoreTable table = getTable(delta);
        assertThat(table.schema().id()).isGreaterThan(main.schema().id());
        write(table, items(1, GenericRow.of(1, 5)));
        write(table, items(1, GenericRow.of(2, 5)));
        ChainSplit split = ChainSplit.from(singleSplit(table), "delta");
        assertThat(readValues(asChainTable(main), split, elementType(main).project("v")))
                .containsExactly(5, 5);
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

    private FileStoreTable createTable(String function, int secondId) throws Exception {
        Schema.Builder schema = aggregationSchema(pair(), function);
        if ("collect".equals(function)) {
            schema.option("fields.items.distinct", "true");
        } else {
            schema.option("fields.items.nested-key", "k");
        }
        FileStoreTable table = createTable(schema.build());
        write(table, items(1, GenericRow.of(1, 5)));
        write(table, items(secondId, GenericRow.of(2, 5)));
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
                        InternalRow item = array.getRow(i, element.getFieldCount());
                        values.add(item.isNullAt(index) ? null : item.getInt(index));
                    }
                });
        return values;
    }
}
