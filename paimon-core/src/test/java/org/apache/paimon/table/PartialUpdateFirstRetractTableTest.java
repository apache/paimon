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
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.Decimal;
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.memory.HeapMemorySegmentPool;
import org.apache.paimon.mergetree.compact.MergeFunction;
import org.apache.paimon.mergetree.compact.MergeFunctionFactory;
import org.apache.paimon.mergetree.compact.aggregate.TestLegacyRetractAggFactory;
import org.apache.paimon.mergetree.localmerge.HashMapLocalMerger;
import org.apache.paimon.options.Options;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.FileSystemSchemaManager;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.StreamTableCommit;
import org.apache.paimon.table.sink.StreamTableWrite;
import org.apache.paimon.table.sink.StreamWriteBuilder;
import org.apache.paimon.table.source.ScanMode;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypeRoot;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowKind;
import org.apache.paimon.types.RowType;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.stream.Stream;

import static org.apache.paimon.testutils.assertj.PaimonAssertions.anyCauseMatches;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Verifies first-retract aggregation through committed data and changelog files. */
class PartialUpdateFirstRetractTableTest {

    private static final int PRECISION = 18;
    private static final int SCALE = 6;

    @TempDir java.nio.file.Path tempDir;

    static Stream<Arguments> changelogAndAmount() {
        return Stream.of("none", "input", "lookup")
                .flatMap(
                        producer ->
                                Stream.of("90", "60")
                                        .map(amount -> Arguments.of(producer, amount)));
    }

    @ParameterizedTest
    @MethodSource("changelogAndAmount")
    void testRetractionAndUpdateInOneBatch(String producer, String amount) throws Exception {
        FileStoreTable table = createTable(producer);
        writeBatch(table, row("90", 1L, "+I"));
        assertThat(readRows(table, ScanMode.ALL)).containsExactly("+I|90|1|+I");

        writeBatch(table, row("90", 2L, "-U"), row(amount, 3L, "+U"));
        assertThat(readRows(table, ScanMode.ALL)).containsExactly("+I|" + amount + "|3|+U");
        if ("input".equals(producer)) {
            assertThat(readRows(table, ScanMode.CHANGELOG))
                    .containsExactlyInAnyOrder("-U|90|2|-U", "+U|" + amount + "|3|+U");
        } else if ("lookup".equals(producer)) {
            assertThat(readRows(table, ScanMode.CHANGELOG))
                    .containsExactlyInAnyOrder("-U|90|1|+I", "+U|" + amount + "|3|+U");
        } else {
            assertThat(table.newSnapshotReader().read().dataSplits())
                    .allSatisfy(
                            split ->
                                    assertThat(split.dataFiles())
                                            .allSatisfy(file -> assertThat(file.level()).isZero()));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"none", "input", "lookup"})
    void testRetractionOnlyBatchBeforeUpdate(String producer) throws Exception {
        FileStoreTable table = createTable(producer);
        writeBatch(table, row("40", 1L, "+I"), row("50", 2L, "+I"));
        writeBatch(table, row("40", 3L, "-U"), row("50", 4L, "-U"));
        assertThat(readRows(table, ScanMode.ALL)).containsExactly("+I|0|4|+I");
        writeBatch(table, row("60", 5L, "+U"));
        assertThat(readRows(table, ScanMode.ALL)).containsExactly("+I|60|5|+U");
    }

    static Stream<Arguments> partialSumsOutsideFieldType() {
        // type, committed sum, retractions of the next commit, expected sum
        String[][] cases = {
            {"DECIMAL(2, 0)", "-80", "-80,-80,60,60", "-40"},
            {"DECIMAL(2, 0)", "-80", "-80,-80,60,50", "-30"},
            {"TINYINT", "-100", "-100,-100,60,60", "-20"},
            {"TINYINT", "-100", "-100,-100,60,50", "-10"}
        };
        List<Arguments> arguments = new ArrayList<>();
        for (String[] c : cases) {
            for (String producer : new String[] {"none", "lookup"}) {
                for (boolean checked : new boolean[] {false, true}) {
                    for (boolean notNull : new boolean[] {false, true}) {
                        arguments.add(
                                Arguments.of(c[0], c[1], c[2], c[3], producer, checked, notNull));
                    }
                }
            }
        }
        return arguments.stream();
    }

    @ParameterizedTest(name = "{0} {1} | {2} -> {3}, {4}, checked={5}, notNull={6}")
    @MethodSource("partialSumsOutsideFieldType")
    void testRetractionFirstPartialSumsOutsideFieldType(
            String type,
            String committed,
            String retractions,
            String expected,
            String producer,
            boolean checked,
            boolean notNull)
            throws Exception {
        // The retractions are merged without the committed sum, so their partial sums leave the
        // field type, although the committed sum and the result fit.
        DataType amountType =
                type.startsWith("DECIMAL") ? DataTypes.DECIMAL(2, 0) : DataTypes.TINYINT();
        Options options = new Options();
        options.set("fields.amount.sum.fail-on-overflow", String.valueOf(checked));
        FileStoreTable table = createTable(producer, "sum", amountType.copy(!notNull), options);
        writeBatch(table, amountRow(amountType, committed, 1L, "+I"));

        String[] amounts = retractions.split(",");
        InternalRow[] rows = new InternalRow[amounts.length];
        for (int i = 0; i < amounts.length; i++) {
            rows[i] = amountRow(amountType, amounts[i], i + 2L, "-U");
        }
        writeBatch(table, rows);
        assertThat(readAmounts(table, amountType)).containsExactly(expected);
    }

    static Stream<Arguments> ignoredRetractionBeforeInserts() {
        // type, committed sum, the next commit, expected sum
        String[][] cases = {
            {"DECIMAL(2, 0)", "10", "-U:-50,+I:90,+I:20,+I:-50", "70"},
            {"TINYINT", "10", "-U:-50,+I:100,+I:50,+I:-50", "110"}
        };
        List<Arguments> arguments = new ArrayList<>();
        for (String[] c : cases) {
            for (String producer : new String[] {"none", "lookup"}) {
                for (boolean checked : new boolean[] {false, true}) {
                    for (boolean notNull : new boolean[] {false, true}) {
                        arguments.add(
                                Arguments.of(c[0], c[1], c[2], c[3], producer, checked, notNull));
                    }
                }
            }
        }
        return arguments.stream();
    }

    @ParameterizedTest(name = "{0} {1} | {2} -> {3}, {4}, checked={5}, notNull={6}")
    @MethodSource("ignoredRetractionBeforeInserts")
    void testIgnoredRetractionBeforeInsertsOutsideFieldType(
            String type,
            String committed,
            String records,
            String expected,
            String producer,
            boolean checked,
            boolean notNull)
            throws Exception {
        // The ignored retraction starts the merge, so the inserts are summed without the
        // committed sum, and their partial sums leave the field type although the result fits.
        DataType amountType =
                type.startsWith("DECIMAL") ? DataTypes.DECIMAL(2, 0) : DataTypes.TINYINT();
        Options options = new Options();
        options.set("fields.amount.ignore-retract", "true");
        options.set("fields.amount.sum.fail-on-overflow", String.valueOf(checked));
        FileStoreTable table = createTable(producer, "sum", amountType.copy(!notNull), options);
        writeBatch(table, amountRow(amountType, committed, 1L, "+I"));

        String[] parts = records.split(",");
        InternalRow[] rows = new InternalRow[parts.length];
        for (int i = 0; i < parts.length; i++) {
            String[] record = parts[i].split(":");
            rows[i] = amountRow(amountType, record[1], i + 2L, record[0]);
        }
        writeBatch(table, rows);
        assertThat(readAmounts(table, amountType)).containsExactly(expected);
    }

    static Stream<Arguments> retractionFirstMergesOutsideFieldType() {
        // committed sum, the next commit, where F flushes the write buffer, expected sum
        String[][] cases = {
            // each flush merges its records separately, the second one from an empty sum
            {"-40", "-U:-80,-U:-20,-U:-20,F,-U:60,-U:40,-U:10", "-30"},
            // the exact sum 130 does not fit, so the merge keeps the result it had before, which
            // is wrong: 50 is expected, see https://github.com/apache/paimon/issues/11636
            {"-80", "-U:-80,+U:40,+I:10", "-30"}
        };
        List<Arguments> arguments = new ArrayList<>();
        for (String[] c : cases) {
            for (String producer : new String[] {"none", "lookup"}) {
                for (boolean checked : new boolean[] {false, true}) {
                    for (boolean notNull : new boolean[] {false, true}) {
                        arguments.add(Arguments.of(c[0], c[1], c[2], producer, checked, notNull));
                    }
                }
            }
        }
        return arguments.stream();
    }

    @ParameterizedTest(name = "{0} | {1} -> {2}, {3}, checked={4}, notNull={5}")
    @MethodSource("retractionFirstMergesOutsideFieldType")
    void testRetractionFirstMergesOutsideFieldType(
            String committed,
            String records,
            String expected,
            String producer,
            boolean checked,
            boolean notNull)
            throws Exception {
        DataType amountType = DataTypes.DECIMAL(2, 0);
        Options options = new Options();
        options.set("fields.amount.sum.fail-on-overflow", String.valueOf(checked));
        FileStoreTable table = createTable(producer, "sum", amountType.copy(!notNull), options);
        writeBatch(table, amountRow(amountType, committed, 1L, "+I"));
        writeRecords(table, amountType, records);
        assertThat(readAmounts(table, amountType)).containsExactly(expected);
    }

    @ParameterizedTest(name = "{0}, checked={1}, notNull={2}")
    @MethodSource("producerCheckedNotNull")
    void testRetractionsAfterRemovingDelete(String producer, boolean checked, boolean notNull)
            throws Exception {
        // The DELETE removes the row, and the merge continues with the retractions from the
        // DELETE payload, as before.
        DataType amountType = DataTypes.DECIMAL(2, 0);
        Options options = new Options();
        options.set("fields.amount.sum.fail-on-overflow", String.valueOf(checked));
        options.set("partial-update.remove-record-on-sequence-group", "seq");
        FileStoreTable table = createTable(producer, "sum", amountType.copy(!notNull), options);
        writeBatch(table, amountRow(amountType, "80", 1L, "+I"));
        if (checked) {
            assertThatThrownBy(() -> writeRecords(table, amountType, "-D:80,-U:-60,-U:10"))
                    .satisfies(
                            anyCauseMatches(
                                    ArithmeticException.class,
                                    "Decimal overflow: 80 - -60 (precision=2, scale=0)"));
            assertThat(readAmounts(table, amountType)).containsExactly("80");
        } else {
            writeRecords(table, amountType, "-D:80,-U:-60,-U:10");
            assertThat(readAmounts(table, amountType)).isEmpty();
        }
    }

    static Stream<Arguments> producerCheckedNotNull() {
        List<Arguments> arguments = new ArrayList<>();
        for (String producer : new String[] {"none", "lookup"}) {
            for (boolean checked : new boolean[] {false, true}) {
                for (boolean notNull : new boolean[] {false, true}) {
                    arguments.add(Arguments.of(producer, checked, notNull));
                }
            }
        }
        return arguments.stream();
    }

    @ParameterizedTest(name = "checked={0}, notNull={1}")
    @MethodSource("checkedNotNull")
    void testRetractionFirstLocalMerge(boolean checked, boolean notNull) throws Exception {
        // The local merger merges each record into the stored one and emits a result each time,
        // so the retractions are merged pairwise.
        DataType amountType = DataTypes.DECIMAL(2, 0).copy(!notNull);
        RowType rowType =
                RowType.of(
                        new DataType[] {DataTypes.INT().notNull(), amountType, DataTypes.BIGINT()},
                        new String[] {"id", "amount", "seq"});
        Options options = new Options();
        options.set("bucket", "1");
        options.set("merge-engine", "partial-update");
        options.set("fields.seq.sequence-group", "amount");
        options.set("fields.amount.aggregate-function", "sum");
        options.set("fields.amount.sum.fail-on-overflow", String.valueOf(checked));
        FileStoreTable table = createTable(rowType, options);
        MergeFunctionFactory<KeyValue> factory =
                PrimaryKeyTableUtils.createMergeFunctionFactory(table.schema());

        HashMapLocalMerger merger =
                new HashMapLocalMerger(
                        rowType,
                        table.schema().primaryKeys(),
                        new HeapMemorySegmentPool(16 * 1024 * 1024, 32 * 1024),
                        factory.create(),
                        null);
        BinaryRow key = BinaryRow.singleColumn(1);
        long sequence = 1;
        for (String amount : new String[] {"-60", "-60", "60"}) {
            merger.put(RowKind.UPDATE_BEFORE, key, GenericRow.of(1, decimal(amount), sequence++));
        }
        List<InternalRow> merged = new ArrayList<>();
        merger.forEach(row -> merged.add(((BinaryRow) row).copy()));
        assertThat(merged).hasSize(1);
        assertThat(merged.get(0).getRowKind()).isEqualTo(RowKind.DELETE);
        assertThat(merged.get(0).getDecimal(1, 2, 0)).isEqualTo(decimal("-60"));

        MergeFunction<KeyValue> function = factory.create();
        function.reset();
        function.add(
                new KeyValue()
                        .replace(key, 0, RowKind.INSERT, GenericRow.of(1, decimal("-30"), 0L)));
        function.add(new KeyValue().replace(key, 1, RowKind.DELETE, merged.get(0)));
        KeyValue result = function.getResult();
        assertThat(result.valueKind()).isEqualTo(RowKind.INSERT);
        assertThat(result.value().getDecimal(1, 2, 0)).isEqualTo(decimal("30"));
    }

    static Stream<Arguments> checkedNotNull() {
        return Stream.of(
                Arguments.of(false, false),
                Arguments.of(false, true),
                Arguments.of(true, false),
                Arguments.of(true, true));
    }

    @ParameterizedTest
    @ValueSource(strings = {"write-only", "full-compaction", "lookup"})
    void testRetractionsOfKeyWithoutRowDependOnLayout(String layout) throws Exception {
        // Records the current results of https://github.com/apache/paimon/issues/11903: a
        // retraction for a key without a row is counted by a read, but dropped by a compaction
        // to the highest level. Key 1 retracts in one commit, key 2 in two commits, key 3 has a
        // row.
        Options options = new Options();
        boolean fullCompaction = "full-compaction".equals(layout);
        if (fullCompaction) {
            options.set("write-only", "false");
        }
        FileStoreTable table =
                createTable(
                        "lookup".equals(layout) ? "lookup" : "none",
                        "sum",
                        DataTypes.INT(),
                        options);
        writeBatch(
                table,
                intRow(1, 5, 1L, "-U"),
                intRow(1, 3, 2L, "-U"),
                intRow(2, 5, 1L, "-U"),
                intRow(3, 20, 1L, "+I"));
        if (fullCompaction) {
            compactFully(table);
        }
        writeBatch(table, intRow(2, 3, 2L, "-U"), intRow(3, 5, 2L, "-U"));
        if (fullCompaction) {
            compactFully(table);
        }
        writeBatch(
                table, intRow(1, 10, 3L, "+I"), intRow(2, 10, 3L, "+I"), intRow(3, 10, 3L, "+I"));

        List<String> expected =
                "write-only".equals(layout)
                        ? Arrays.asList("1=2", "2=2", "3=25")
                        : Arrays.asList("1=10", "2=10", "3=25");
        assertThat(readIntAmounts(table)).containsExactlyElementsOf(expected);
    }

    @Test
    void testNotNullSumWithSkippedSequenceGroup() throws Exception {
        FileStoreTable table =
                createTable(
                        "none",
                        "sum",
                        DataTypes.DECIMAL(PRECISION, SCALE).notNull(),
                        new Options());
        writeBatch(table, row("17", 1L, "+I"));
        writeBatch(table, row("1", null, "-U"), row("2", null, "-U"));
        assertThat(readRows(table, ScanMode.ALL)).containsExactly("+I|17|1|+I");

        writeBatch(table, row("3", null, "-U"), row("5", 2L, "+U"));
        assertThat(readRows(table, ScanMode.ALL)).containsExactly("+I|22|2|+U");
    }

    @Test
    void testNotNullProductWithRetractionOnlyBatch() throws Exception {
        FileStoreTable table =
                createTable(
                        "none",
                        "product",
                        DataTypes.DECIMAL(PRECISION, SCALE).notNull(),
                        new Options());
        writeBatch(table, row("7", 1L, "+I"), row("1", 2L, "+I"), row("1", 3L, "+I"));
        writeBatch(table, row("1", 4L, "-U"), row("1", 5L, "-U"));
        assertThat(readRows(table, ScanMode.ALL)).containsExactly("+I|7|5|+I");
    }

    @ParameterizedTest
    @ValueSource(strings = {"none", "lookup"})
    void testPostponeWriterAcceptsRetractionOfCheckedSumMinimum(String producer) throws Exception {
        Options options = new Options();
        options.set("bucket", "-2");
        options.set("fields.amount.sum.fail-on-overflow", "true");
        FileStoreTable table = createTable(producer, "sum", DataTypes.BIGINT().notNull(), options);
        writeStream(table, 0, minRow(1L, "+I"));
        // a new writer validates its first retraction again
        writeStream(table, 1, minRow(2L, "-U"));

        List<Long> amounts = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                table.newRead()
                        .createReader(
                                new ArrayList<>(table.newSnapshotReader().read().dataSplits()))) {
            reader.forEachRemaining(row -> amounts.add(row.getLong(1)));
        }
        // postpone files are not merged until they are assigned to buckets
        assertThat(amounts).containsExactlyInAnyOrder(Long.MIN_VALUE, Long.MIN_VALUE);
    }

    @Test
    void testPostponeWriterRejectsUnsupportedRetraction() throws Exception {
        Options options = new Options();
        options.set("bucket", "-2");
        FileStoreTable table = createTable("none", "max", DataTypes.BIGINT().notNull(), options);
        writeStream(table, 0, minRow(1L, "+I"));
        assertThatThrownBy(() -> writeStream(table, 1, minRow(2L, "-U")))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessage(
                        "Aggregate function 'max' does not support retraction, If you allow this"
                                + " function to ignore retraction messages, you can configure"
                                + " 'fields.${field_name}.ignore-retract'='true'.");
    }

    @Test
    void testPostponeWriterRejectsRetractionOfZeroProduct() throws Exception {
        Options options = new Options();
        options.set("bucket", "-2");
        FileStoreTable table =
                createTable("none", "product", DataTypes.BIGINT().notNull(), options);
        writeStream(table, 0, GenericRow.of(1L, 3L, 1L, BinaryString.fromString("+I")));
        // a merge divides by the retracted value
        assertThatThrownBy(
                        () ->
                                writeStream(
                                        table,
                                        1,
                                        GenericRow.of(1L, 0L, 2L, BinaryString.fromString("-U"))))
                .isInstanceOf(ArithmeticException.class)
                .hasMessage("/ by zero");
    }

    @Test
    void testPostponeWriterOnlyChecksSetSequenceGroups() throws Exception {
        // amount is summed and ordered by seq, peak is a max ordered by peak_seq
        RowType rowType =
                RowType.of(
                        new DataType[] {
                            DataTypes.BIGINT().notNull(),
                            DataTypes.BIGINT(),
                            DataTypes.BIGINT(),
                            DataTypes.BIGINT(),
                            DataTypes.BIGINT(),
                            DataTypes.STRING()
                        },
                        new String[] {"id", "amount", "seq", "peak", "peak_seq", "op"});
        Options options = new Options();
        options.set("bucket", "-2");
        options.set("merge-engine", "partial-update");
        options.set("fields.seq.sequence-group", "amount");
        options.set("fields.amount.aggregate-function", "sum");
        options.set("fields.peak_seq.sequence-group", "peak");
        options.set("fields.peak.aggregate-function", "max");
        options.set("rowkind.field", "op");
        FileStoreTable table = createTable(rowType, options);
        writeStream(table, 0, GenericRow.of(1L, 5L, 1L, 7L, 1L, BinaryString.fromString("+I")));

        // a retraction of only the sum group is accepted, as a merge skips the max group
        writeStream(table, 1, GenericRow.of(1L, 5L, 2L, null, null, BinaryString.fromString("-U")));
        // a retraction of the max group is still rejected by the same writer
        StreamWriteBuilder builder = table.newStreamWriteBuilder();
        try (StreamTableWrite write = builder.newWrite()) {
            write.write(GenericRow.of(1L, 5L, 3L, null, null, BinaryString.fromString("-U")));
            assertThatThrownBy(
                            () ->
                                    write.write(
                                            GenericRow.of(
                                                    1L,
                                                    null,
                                                    null,
                                                    7L,
                                                    2L,
                                                    BinaryString.fromString("-U"))))
                    .isInstanceOf(UnsupportedOperationException.class)
                    .hasMessageContaining("Aggregate function 'max' does not support retraction");
        }
    }

    @Test
    void testPostponeWriterAcceptsRetractionOfLegacyAggregator() throws Exception {
        Options options = new Options();
        options.set("bucket", "-2");
        FileStoreTable table =
                createTable(
                        "none",
                        TestLegacyRetractAggFactory.NAME,
                        DataTypes.BIGINT().notNull(),
                        options);
        writeStream(table, 0, minRow(1L, "+I"));
        writeStream(table, 1, minRow(2L, "-U"));
        assertThat(table.newSnapshotReader().read().dataSplits()).isNotEmpty();
    }

    @Test
    void testPostponeWriterChecksNestedKeyOfEveryRetraction() throws Exception {
        RowType rowType =
                RowType.of(
                        new DataType[] {
                            DataTypes.BIGINT().notNull(),
                            DataTypes.ARRAY(
                                    DataTypes.ROW(
                                            DataTypes.FIELD(4, "k", DataTypes.INT()),
                                            DataTypes.FIELD(5, "v", DataTypes.INT()))),
                            DataTypes.BIGINT(),
                            DataTypes.STRING()
                        },
                        new String[] {"id", "items", "seq", "op"});
        Options options = new Options();
        options.set("bucket", "-2");
        options.set("merge-engine", "partial-update");
        options.set("fields.seq.sequence-group", "items");
        options.set("fields.items.aggregate-function", "nested_update");
        options.set("fields.items.nested-key", "k");
        options.set("fields.items.nested-key-null-strategy", "error");
        options.set("rowkind.field", "op");
        FileStoreTable table = createTable(rowType, options);
        writeStream(table, 0, nestedRow(1, 1L, "+I"));

        // a new writer rejects a retraction whose nested key is null, as a merge does
        assertThatThrownBy(() -> writeStream(table, 1, nestedRow(null, 2L, "-U")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(
                        "Nested key contains null values. Primary key fields must not be null.");
        // a writer that accepted a retraction still checks the next one
        StreamWriteBuilder builder = table.newStreamWriteBuilder();
        try (StreamTableWrite write = builder.newWrite()) {
            write.write(nestedRow(1, 3L, "-U"));
            assertThatThrownBy(() -> write.write(nestedRow(null, 4L, "-U")))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage(
                            "Nested key contains null values. Primary key fields must not be null.");
        }
    }

    private GenericRow nestedRow(Integer key, long sequence, String op) {
        return GenericRow.of(
                1L,
                new GenericArray(new Object[] {GenericRow.of(key, 1)}),
                sequence,
                BinaryString.fromString(op));
    }

    private void writeStream(FileStoreTable table, long commitId, InternalRow row)
            throws Exception {
        StreamWriteBuilder builder = table.newStreamWriteBuilder();
        try (IOManager ioManager = IOManager.create(tempDir.toString());
                StreamTableWrite write = builder.newWrite();
                StreamTableCommit commit = builder.newCommit()) {
            write.withIOManager(ioManager);
            write.write(row);
            commit.commit(commitId, write.prepareCommit(false, commitId));
        }
    }

    private GenericRow minRow(long sequence, String op) {
        return GenericRow.of(1L, Long.MIN_VALUE, sequence, BinaryString.fromString(op));
    }

    private FileStoreTable createTable(String producer) throws Exception {
        Options options = new Options();
        options.set("sequence.field", "seq");
        return createTable(producer, "sum", DataTypes.DECIMAL(PRECISION, SCALE), options);
    }

    private FileStoreTable createTable(
            String producer, String aggregate, DataType amountType, Options options)
            throws Exception {
        RowType rowType =
                RowType.of(
                        new DataType[] {
                            DataTypes.BIGINT().notNull(),
                            amountType,
                            DataTypes.BIGINT(),
                            DataTypes.STRING()
                        },
                        new String[] {"id", "amount", "seq", "op"});
        if (!options.containsKey("bucket")) {
            options.set("bucket", "1");
        }
        options.set("merge-engine", "partial-update");
        options.set("fields.seq.sequence-group", "amount");
        options.set("fields.amount.aggregate-function", aggregate);
        options.set("rowkind.field", "op");
        options.set("changelog-producer", producer);
        if (!options.containsKey("write-only")) {
            options.set("write-only", String.valueOf(!"lookup".equals(producer)));
        }
        return createTable(rowType, options);
    }

    private FileStoreTable createTable(RowType rowType, Options options) throws Exception {
        Path path = new Path(tempDir.toUri());
        LocalFileIO fileIO = LocalFileIO.create();
        new FileSystemSchemaManager(fileIO, path)
                .createTable(
                        new Schema(
                                rowType.getFields(),
                                Collections.emptyList(),
                                Collections.singletonList("id"),
                                options.toMap(),
                                ""));
        return FileStoreTableFactory.create(fileIO, path);
    }

    private void writeBatch(FileStoreTable table, InternalRow... rows) throws Exception {
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (IOManager ioManager = IOManager.create(tempDir.toString());
                BatchTableWrite write = builder.newWrite().withIOManager(ioManager);
                BatchTableCommit commit = builder.newCommit()) {
            for (InternalRow row : rows) {
                write.write(row);
            }
            commit.commit(write.prepareCommit());
        }
    }

    private void compactFully(FileStoreTable table) throws Exception {
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (IOManager ioManager = IOManager.create(tempDir.toString());
                BatchTableWrite write = builder.newWrite().withIOManager(ioManager);
                BatchTableCommit commit = builder.newCommit()) {
            write.compact(BinaryRow.EMPTY_ROW, 0, true);
            commit.commit(write.prepareCommit());
        }
    }

    private GenericRow intRow(long id, int amount, long sequence, String op) {
        return GenericRow.of(id, amount, sequence, BinaryString.fromString(op));
    }

    private List<String> readIntAmounts(FileStoreTable table) throws Exception {
        List<String> result = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                table.newRead()
                        .createReader(
                                new ArrayList<>(table.newSnapshotReader().read().dataSplits()))) {
            reader.forEachRemaining(row -> result.add(row.getLong(0) + "=" + row.getInt(1)));
        }
        return result;
    }

    /** Writes records like "-U:-80" in one commit, where "F" flushes the write buffer. */
    private void writeRecords(FileStoreTable table, DataType type, String records)
            throws Exception {
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (IOManager ioManager = IOManager.create(tempDir.toString());
                BatchTableWrite write = builder.newWrite().withIOManager(ioManager);
                BatchTableCommit commit = builder.newCommit()) {
            long sequence = 2;
            for (String record : records.split(",")) {
                if (record.equals("F")) {
                    write.compact(BinaryRow.EMPTY_ROW, 0, false);
                    continue;
                }
                String[] parts = record.split(":");
                write.write(amountRow(type, parts[1], sequence++, parts[0]));
            }
            commit.commit(write.prepareCommit());
        }
    }

    private static Decimal decimal(String amount) {
        return Decimal.fromBigDecimal(new BigDecimal(amount), 2, 0);
    }

    private GenericRow row(String amount, Long sequence, String op) {
        return GenericRow.of(
                1L,
                Decimal.fromBigDecimal(new BigDecimal(amount), PRECISION, SCALE),
                sequence,
                BinaryString.fromString(op));
    }

    private GenericRow amountRow(DataType type, String amount, long sequence, String op) {
        Object value =
                type.getTypeRoot() == DataTypeRoot.DECIMAL
                        ? Decimal.fromBigDecimal(new BigDecimal(amount), 2, 0)
                        : Byte.parseByte(amount);
        return GenericRow.of(1L, value, sequence, BinaryString.fromString(op));
    }

    private List<String> readAmounts(FileStoreTable table, DataType type) throws Exception {
        List<String> result = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                table.newRead()
                        .createReader(
                                new ArrayList<>(table.newSnapshotReader().read().dataSplits()))) {
            reader.forEachRemaining(
                    row ->
                            result.add(
                                    row.isNullAt(1)
                                            ? "null"
                                            : type.getTypeRoot() == DataTypeRoot.DECIMAL
                                                    ? row.getDecimal(1, 2, 0)
                                                            .toBigDecimal()
                                                            .toPlainString()
                                                    : String.valueOf(row.getByte(1))));
        }
        return result;
    }

    private List<String> readRows(FileStoreTable table, ScanMode mode) throws Exception {
        List<String> result = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                table.newRead()
                        .createReader(
                                new ArrayList<>(
                                        table.newSnapshotReader()
                                                .withMode(mode)
                                                .read()
                                                .dataSplits()))) {
            reader.forEachRemaining(
                    row ->
                            result.add(
                                    row.getRowKind().shortString()
                                            + "|"
                                            + row.getDecimal(1, PRECISION, SCALE)
                                                    .toBigDecimal()
                                                    .stripTrailingZeros()
                                                    .toPlainString()
                                            + "|"
                                            + row.getLong(2)
                                            + "|"
                                            + row.getString(3)));
        }
        return result;
    }
}
