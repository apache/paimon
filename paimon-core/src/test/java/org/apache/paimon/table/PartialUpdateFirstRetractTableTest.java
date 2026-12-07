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

import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.Decimal;
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.mergetree.compact.aggregate.TestLegacyRetractAggFactory;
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
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.stream.Stream;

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
        options.set("write-only", String.valueOf(!"lookup".equals(producer)));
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

    private GenericRow row(String amount, Long sequence, String op) {
        return GenericRow.of(
                1L,
                Decimal.fromBigDecimal(new BigDecimal(amount), PRECISION, SCALE),
                sequence,
                BinaryString.fromString(op));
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
