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
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.BinaryVector;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.format.FileFormat;
import org.apache.paimon.format.UnloadableFormatFactory;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.options.Options;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests LIMIT pushdown guards when files or individual records can be skipped at read time. */
class LimitSkipRecordsTest extends TableTestBase {

    @ParameterizedTest
    @CsvSource({"false,false", "false,true", "true,false", "true,true"})
    void testLimitKeepsLaterSplitsWhenIgnoringUnreadableFile(boolean dataEvolution, boolean corrupt)
            throws Exception {
        Identifier id = identifier("t_ignore_" + dataEvolution + "_" + corrupt);
        FileStoreTable table = createTwoSplitTable(id, "json", dataEvolution);

        ReadBuilder complete = table.newReadBuilder().withLimit(4);
        List<Split> completeSplits = complete.newScan().plan().splits();
        assertThat(completeSplits).hasSize(1);
        assertThat(readIds(complete)).containsExactly(0, 1, 2, 3);

        String unreadableFile = ((DataSplit) completeSplits.get(0)).dataFiles().get(0).fileName();
        FileStoreTable ignoring = withUnreadableFile(table, unreadableFile, corrupt);
        ReadBuilder read = ignoring.newReadBuilder().withLimit(4);
        assertThat(read.newScan().plan().splits()).hasSize(2);
        assertThat(readIds(read)).containsExactly(4, 5, 6, 7);
    }

    @ParameterizedTest
    @CsvSource({"false,{not-valid-json", "false,null", "true,{not-valid-json", "true,null"})
    void testLimitKeepsLaterSplitsWhenSkippingJsonParseErrors(boolean dataEvolution, String badLine)
            throws Exception {
        Identifier id =
                identifier(
                        "t_json_"
                                + dataEvolution
                                + "_"
                                + (badLine.equals("null") ? "null" : "bad"));
        FileStoreTable table = createTwoSplitTable(id, "json", dataEvolution);

        List<Split> splits = table.newReadBuilder().withLimit(4).newScan().plan().splits();
        assertThat(splits).hasSize(1);
        DataFileMeta firstFile = ((DataSplit) splits.get(0)).dataFiles().get(0);
        replaceJsonLine(table, firstFile, 1, badLine);

        FileStoreTable ignoreParseErrors =
                table.copy(Collections.singletonMap("json.ignore-parse-errors", "true"));
        ReadBuilder read = ignoreParseErrors.newReadBuilder().withLimit(4);
        assertThat(read.newScan().plan().splits()).hasSize(2);
        assertThat(readIds(read)).containsExactly(0, 2, 3, 4, 5, 6, 7);
    }

    @Test
    void testMixedJsonAndParquetSplitsDoNotDropEarlierJsonSplit() throws Exception {
        Identifier id = identifier("t_mixed_json_parquet");
        Schema.Builder schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("v", DataTypes.STRING())
                        .option(CoreOptions.BUCKET.key(), "-1")
                        .option(CoreOptions.FILE_FORMAT.key(), "json")
                        .option(CoreOptions.FILE_COMPRESSION.key(), "none")
                        .option(CoreOptions.SOURCE_SPLIT_TARGET_SIZE.key(), "1 b");
        catalog.createTable(id, schema.build(), false);
        FileStoreTable table = (FileStoreTable) catalog.getTable(id);
        writeBatch(table, 0, 4);

        catalog.alterTable(
                id, SchemaChange.setOption(CoreOptions.FILE_FORMAT.key(), "parquet"), false);
        table = (FileStoreTable) catalog.getTable(id);
        writeBatch(table, 4, 8);

        List<Split> splits = table.newReadBuilder().withLimit(4).newScan().plan().splits();
        assertThat(splits).hasSize(1);
        DataFileMeta jsonFile = ((DataSplit) splits.get(0)).dataFiles().get(0);
        replaceJsonLine(table, jsonFile, 1, "{not-valid-json");

        FileStoreTable ignoreParseErrors =
                table.copy(Collections.singletonMap("json.ignore-parse-errors", "true"));
        ReadBuilder read = ignoreParseErrors.newReadBuilder().withLimit(4);
        assertThat(read.newScan().plan().splits()).hasSize(2);
        assertThat(readIds(read)).containsExactly(0, 2, 3, 4, 5, 6, 7);
    }

    @Test
    void testLimitDoesNotFailWhenUnprojectedFormatPluginIsUnavailable() throws Exception {
        Identifier id = identifier("t_unloadable_limit");
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("u", DataTypes.VECTOR(2, DataTypes.FLOAT()))
                        .option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true")
                        .option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true")
                        .option(
                                CoreOptions.VECTOR_FILE_FORMAT.key(),
                                UnloadableFormatFactory.IDENTIFIER)
                        .option(CoreOptions.FILE_COMPRESSION.key(), "none")
                        .build();
        catalog.createTable(id, schema, false);
        FileStoreTable writeTable = (FileStoreTable) catalog.getTable(id);
        try (BatchTableWrite write = writeTable.newBatchWriteBuilder().newWrite();
                BatchTableCommit commit = writeTable.newBatchWriteBuilder().newCommit()) {
            for (int i = 0; i < 4; i++) {
                write.write(
                        GenericRow.of(i, BinaryVector.fromPrimitiveArray(new float[] {i, i + 1})));
            }
            commit.commit(write.prepareCommit());
        }

        FileStoreTable table = (FileStoreTable) catalog.getTable(id);
        RowType readType = RowType.of(SpecialFields.ROW_ID);
        UnloadableFormatFactory.setLoadable(false);
        try {
            ReadBuilder read = table.newReadBuilder().withReadType(readType).withLimit(2);
            List<Split> splits = read.newScan().plan().splits();
            assertThat(splits).hasSize(1);
            List<Long> rowIds = new ArrayList<>();
            try (RecordReader<InternalRow> reader = read.newRead().createReader(splits)) {
                reader.forEachRemaining(row -> rowIds.add(row.getLong(0)));
            }
            assertThat(rowIds).startsWith(0L, 1L);
        } finally {
            UnloadableFormatFactory.setLoadable(true);
        }
    }

    @Test
    void testSingleFileLimitDoesNotTruncatePhysicalSelectionWhenSkippingJsonErrors()
            throws Exception {
        Identifier id = identifier("t_single_file_json_limit");
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("v", DataTypes.STRING())
                        .option(CoreOptions.BUCKET.key(), "-1")
                        .option(CoreOptions.FILE_FORMAT.key(), "json")
                        .option(CoreOptions.FILE_COMPRESSION.key(), "none")
                        .build();
        catalog.createTable(id, schema, false);
        FileStoreTable table = (FileStoreTable) catalog.getTable(id);
        writeBatch(table, 0, 6);

        List<Split> splits = table.newReadBuilder().newScan().plan().splits();
        assertThat(splits).hasSize(1);
        DataFileMeta file = ((DataSplit) splits.get(0)).dataFiles().get(0);
        replaceJsonLine(table, file, 1, "{not-valid-json");

        FileStoreTable ignoreParseErrors =
                table.copy(Collections.singletonMap("json.ignore-parse-errors", "true"));
        ReadBuilder read = ignoreParseErrors.newReadBuilder().withLimit(4);
        assertThat(readIds(read)).containsExactly(0, 2, 3, 4);
    }

    @Test
    void testPrimaryKeyLimitKeepsOtherBucketsWhenSkippingJsonErrors() throws Exception {
        Identifier id = identifier("t_pk_json_limit");
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("v", DataTypes.STRING())
                        .primaryKey("id")
                        .option(CoreOptions.BUCKET.key(), "2")
                        .option(CoreOptions.FILE_FORMAT.key(), "json")
                        .option(CoreOptions.FILE_COMPRESSION.key(), "none")
                        .build();
        catalog.createTable(id, schema, false);
        FileStoreTable table = (FileStoreTable) catalog.getTable(id);
        writeBatch(table, 0, 12);

        List<Split> allSplits = table.newReadBuilder().newScan().plan().splits();
        assertThat(allSplits).hasSize(2);
        DataSplit firstSplit = (DataSplit) allSplits.get(0);
        int firstBucketRowCount = (int) firstSplit.rowCount();
        assertThat(firstBucketRowCount).isGreaterThanOrEqualTo(4);

        java.nio.file.Path firstFilePath =
                Paths.get(table.location().toUri().getPath())
                        .resolve("bucket-" + firstSplit.bucket())
                        .resolve(firstSplit.dataFiles().get(0).fileName());
        List<String> lines =
                new ArrayList<>(Files.readAllLines(firstFilePath, StandardCharsets.UTF_8));
        lines.set(0, "{not-valid-json");
        Files.write(firstFilePath, lines, StandardCharsets.UTF_8);

        FileStoreTable ignoreParseErrors =
                table.copy(Collections.singletonMap("json.ignore-parse-errors", "true"));
        ReadBuilder read = ignoreParseErrors.newReadBuilder().withLimit(firstBucketRowCount);
        assertThat(read.newScan().plan().splits()).hasSize(2);
        assertThat(readIds(read)).hasSizeGreaterThanOrEqualTo(firstBucketRowCount);
    }

    @Test
    void testFormatCanSkipRecordsFlags() {
        assertThat(FileFormat.fromIdentifier("parquet", new Options()).canSkipRecords()).isFalse();
        assertThat(FileFormat.fromIdentifier("json", new Options()).canSkipRecords()).isFalse();
        assertThat(
                        FileFormat.fromIdentifier(
                                        "json",
                                        new Options(
                                                Collections.singletonMap(
                                                        "json.ignore-parse-errors", "true")))
                                .canSkipRecords())
                .isTrue();

        assertThat(FileFormat.fromIdentifier("csv", new Options()).canSkipRecords()).isFalse();
        assertThat(
                        FileFormat.fromIdentifier(
                                        "csv",
                                        new Options(
                                                Collections.singletonMap(
                                                        "csv.mode", "DROPMALFORMED")))
                                .canSkipRecords())
                .isTrue();
        assertThat(
                        FileFormat.fromIdentifier(
                                        "csv",
                                        new Options(
                                                Collections.singletonMap(
                                                        "csv.skip-empty-lines", "true")))
                                .canSkipRecords())
                .isTrue();

        assertThat(FileFormat.fromIdentifier("orc", new Options()).canSkipRecords()).isFalse();
        assertThat(
                        FileFormat.fromIdentifier(
                                        "orc",
                                        new Options(
                                                Collections.singletonMap(
                                                        "orc.skip.corrupt.data", "true")))
                                .canSkipRecords())
                .isTrue();
    }

    private FileStoreTable createTwoSplitTable(Identifier id, String format, boolean dataEvolution)
            throws Exception {
        Schema.Builder schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("v", DataTypes.STRING())
                        .option(CoreOptions.BUCKET.key(), "-1")
                        .option(CoreOptions.FILE_FORMAT.key(), format)
                        .option(CoreOptions.FILE_COMPRESSION.key(), "none")
                        .option(CoreOptions.SOURCE_SPLIT_TARGET_SIZE.key(), "1 b");
        if (dataEvolution) {
            schema.option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true")
                    .option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true");
        }
        catalog.createTable(id, schema.build(), false);
        FileStoreTable table = (FileStoreTable) catalog.getTable(id);
        writeBatch(table, 0, 4);
        writeBatch(table, 4, 8);
        return (FileStoreTable) catalog.getTable(id);
    }

    private void writeBatch(FileStoreTable table, int start, int end) throws Exception {
        try (BatchTableWrite write = table.newBatchWriteBuilder().newWrite();
                BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
            for (int i = start; i < end; i++) {
                write.write(GenericRow.of(i, BinaryString.fromString("v" + i)));
            }
            commit.commit(write.prepareCommit());
        }
    }

    private static List<Integer> readIds(ReadBuilder read) throws IOException {
        List<Integer> ids = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                read.newRead().createReader(read.newScan().plan())) {
            reader.forEachRemaining(row -> ids.add(row.getInt(0)));
        }
        return ids;
    }

    private static void replaceJsonLine(
            FileStoreTable table, DataFileMeta file, int lineIndex, String replacement)
            throws IOException {
        java.nio.file.Path path =
                Paths.get(table.location().toUri().getPath())
                        .resolve("bucket-0")
                        .resolve(file.fileName());
        List<String> lines = new ArrayList<>(Files.readAllLines(path, StandardCharsets.UTF_8));
        lines.set(lineIndex, replacement);
        Files.write(path, lines, StandardCharsets.UTF_8);
    }

    private static FileStoreTable withUnreadableFile(
            FileStoreTable table, String fileName, boolean corrupt) {
        LocalFileIO fileIO =
                new LocalFileIO() {
                    @Override
                    public SeekableInputStream newInputStream(Path path) throws IOException {
                        if (path.getName().equals(fileName)) {
                            throw new IOException("Cannot open " + fileName);
                        }
                        return super.newInputStream(path);
                    }

                    @Override
                    public boolean exists(Path path) throws IOException {
                        return (corrupt || !path.getName().equals(fileName)) && super.exists(path);
                    }
                };
        Map<String, String> options = new HashMap<>();
        options.put(
                (corrupt ? CoreOptions.SCAN_IGNORE_CORRUPT_FILE : CoreOptions.SCAN_IGNORE_LOST_FILE)
                        .key(),
                "true");
        return FileStoreTableFactory.create(fileIO, table.location(), table.schema()).copy(options);
    }
}
