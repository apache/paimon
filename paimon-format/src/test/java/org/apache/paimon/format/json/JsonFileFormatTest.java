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

package org.apache.paimon.format.json;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.BinaryVector;
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericMap;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalMap;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.data.serializer.InternalRowSerializer;
import org.apache.paimon.format.FileFormat;
import org.apache.paimon.format.FileFormatFactory;
import org.apache.paimon.format.FormatReadWriteTest;
import org.apache.paimon.format.FormatReaderContext;
import org.apache.paimon.format.FormatWriter;
import org.apache.paimon.format.FormatWriterFactory;
import org.apache.paimon.format.HadoopCompressionType;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.PositionOutputStream;
import org.apache.paimon.options.Options;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.time.Instant;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.TimeZone;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** Test for {@link JsonFileFormat}. */
public class JsonFileFormatTest extends FormatReadWriteTest {

    protected JsonFileFormatTest() {
        super("json");
    }

    @Override
    protected FileFormat fileFormat() {
        Options options = new Options();
        options.set(CoreOptions.FILE_COMPRESSION, compression());
        return new JsonFileFormat(new FileFormatFactory.FormatContext(options, 1024, 1024));
    }

    @Override
    public String compression() {
        return HadoopCompressionType.NONE.value();
    }

    @ParameterizedTest
    @CsvSource({
        "0, 2024-01-01T00:00:00Z",
        "3, 2024-01-01T00:00:00.120Z",
        "6, 2024-01-01T00:00:00.123456Z",
        "9, 2024-01-01T00:00:00.123456789Z",
        "0, 9999-12-31T23:59:59Z",
        "0, 0001-01-01T00:00:00Z",
        "9, +10000-01-01T14:58:59.999999999Z",
        "9, -0001-12-31T09:01:00.000000000Z"
    })
    void testTimestampLtzAcrossTimeZones(int precision, String utc) throws IOException {
        RowType type = RowType.of(DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(precision));
        Timestamp value = Timestamp.fromInstant(Instant.parse(utc));
        List<String> zones = Arrays.asList("Asia/Shanghai", "America/New_York", "UTC");
        TimeZone original = TimeZone.getDefault();
        try {
            for (String writerZone : zones) {
                TimeZone.setDefault(TimeZone.getTimeZone(writerZone));
                String json = writeToJson(new Options(), type, GenericRow.of(value), "ltz").trim();
                for (String readerZone : zones) {
                    TimeZone.setDefault(TimeZone.getTimeZone(readerZone));
                    assertThat(readRawJson(type, json).get(0).getTimestamp(0, precision))
                            .as("written in %s, read in %s", writerZone, readerZone)
                            .isEqualTo(value);
                }
                assertThat(json).isEqualTo("{\"f0\":\"" + utc + "\"}");
            }
        } finally {
            TimeZone.setDefault(original);
        }
    }

    @Test
    void testNestedTimestampLtz() throws IOException {
        DataType ltz = DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(9);
        RowType type =
                RowType.of(DataTypes.ARRAY(ltz), DataTypes.ROW(ltz), DataTypes.MAP(ltz, ltz));
        Timestamp value = Timestamp.fromInstant(Instant.parse("2024-01-01T00:00:00.123456789Z"));
        GenericRow row =
                GenericRow.of(
                        new GenericArray(new Timestamp[] {value}),
                        GenericRow.of(value),
                        new GenericMap(Collections.singletonMap(value, value)));
        TimeZone original = TimeZone.getDefault();
        try {
            TimeZone.setDefault(TimeZone.getTimeZone("Asia/Shanghai"));
            String json = writeToJson(new Options(), type, row, "nested_ltz").trim();
            TimeZone.setDefault(TimeZone.getTimeZone("America/New_York"));
            InternalRow result = readRawJson(type, json).get(0);
            assertThat(result.getArray(0).getTimestamp(0, 9)).isEqualTo(value);
            assertThat(result.getRow(1, 1).getTimestamp(0, 9)).isEqualTo(value);
            assertThat(result.getMap(2).keyArray().getTimestamp(0, 9)).isEqualTo(value);
            assertThat(result.getMap(2).valueArray().getTimestamp(0, 9)).isEqualTo(value);
        } finally {
            TimeZone.setDefault(original);
        }
    }

    @Test
    void testLegacyTimestampLtzAndPlainTimestamp() throws IOException {
        TimeZone original = TimeZone.getDefault();
        try {
            TimeZone.setDefault(TimeZone.getTimeZone("Asia/Shanghai"));
            String json = "{\"f0\":\"2024-01-01 08:00:00.000\"}";
            RowType ltz = RowType.of(DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(3));
            assertThat(readRawJson(ltz, json).get(0).getTimestamp(0, 3))
                    .isEqualTo(Timestamp.fromInstant(Instant.parse("2024-01-01T00:00:00Z")));

            RowType plain = RowType.of(DataTypes.TIMESTAMP(3));
            Timestamp value = Timestamp.fromLocalDateTime(LocalDateTime.of(2024, 1, 1, 8, 0));
            assertThat(writeToJson(new Options(), plain, GenericRow.of(value), "plain").trim())
                    .isEqualTo(json);
            TimeZone.setDefault(TimeZone.getTimeZone("America/New_York"));
            assertThat(readRawJson(plain, json).get(0).getTimestamp(0, 3)).isEqualTo(value);
        } finally {
            TimeZone.setDefault(original);
        }
    }

    @Test
    public void testValidateRejectsUnsupportedNestedType() {
        JsonFileFormat format =
                new JsonFileFormat(new FileFormatFactory.FormatContext(new Options(), 1024, 1024));

        // VARIANT is not in the supported set, so it must be rejected wherever it is nested.
        List<RowType> rejected =
                Arrays.asList(
                        RowType.of(DataTypes.ARRAY(DataTypes.VARIANT())),
                        RowType.of(DataTypes.MAP(DataTypes.VARIANT(), DataTypes.STRING())),
                        RowType.of(DataTypes.MAP(DataTypes.STRING(), DataTypes.VARIANT())),
                        RowType.of(DataTypes.ROW(DataTypes.INT(), DataTypes.VARIANT())),
                        RowType.of(DataTypes.ARRAY(DataTypes.ROW(DataTypes.VARIANT()))));
        for (RowType rowType : rejected) {
            assertThatThrownBy(() -> format.validateDataFields(rowType))
                    .isInstanceOf(UnsupportedOperationException.class)
                    .hasMessageContaining("Unsupported data type for JSON format");
        }

        // Supported types nested the same way still validate.
        format.validateDataFields(
                RowType.of(
                        DataTypes.ARRAY(DataTypes.STRING()),
                        DataTypes.MAP(DataTypes.STRING(), DataTypes.INT()),
                        DataTypes.ROW(DataTypes.INT(), DataTypes.ARRAY(DataTypes.DOUBLE()))));
    }

    @Test
    public void testUnresolvableCastFailsWithClearMessage() throws Exception {
        JsonFileFormat format =
                new JsonFileFormat(new FileFormatFactory.FormatContext(new Options(), 1024, 1024));

        Path testFile = new Path(parent, "unresolvable_cast_" + UUID.randomUUID() + ".json");
        try (PositionOutputStream out = fileIO.newOutputStream(testFile, true)) {
            out.write("{\"f0\":{\"a\":1}}".getBytes(StandardCharsets.UTF_8));
        }

        // MULTISET has no cast rule from STRING. A format table is created without going
        // through SchemaValidation, so such a column reaches the reader.
        RowType rowType =
                RowType.of(
                        new DataType[] {DataTypes.MULTISET(DataTypes.STRING())},
                        new String[] {"f0"});

        try (RecordReader<InternalRow> reader =
                format.createReaderFactory(() -> rowType, rowType, new ArrayList<>())
                        .createReader(
                                new FormatReaderContext(
                                        fileIO,
                                        testFile,
                                        fileIO.getFileSize(testFile),
                                        null,
                                        null))) {
            assertThatThrownBy(() -> reader.forEachRemaining(row -> {}))
                    .hasRootCauseInstanceOf(UnsupportedOperationException.class)
                    .hasRootCauseMessage("Unsupported data type for JSON format: MULTISET<STRING>");
        }
    }

    @Test
    public void testIgnoreParseErrorsEnabled() throws IOException {
        RowType rowType = DataTypes.ROW(DataTypes.INT().notNull(), DataTypes.STRING());

        Options options = new Options();
        options.set(JsonOptions.JSON_IGNORE_PARSE_ERRORS, true);

        FileFormat format =
                new JsonFileFormat(new FileFormatFactory.FormatContext(options, 1024, 1024));

        Path testFile = new Path(parent, "test_ignore_errors_" + UUID.randomUUID() + ".json");

        // Write test data with some malformed JSON lines
        try (PositionOutputStream out = fileIO.newOutputStream(testFile, false)) {
            String validJson1 = "{\"f0\":1,\"f1\":\"Alice\"}\n";
            String invalidJson =
                    "{\"f0\":invalid,\"f1\":\"Bob\"\n"; // Missing closing brace and invalid value
            String validJson2 = "{\"f0\":3,\"f1\":\"Charlie\"}\n";
            String anotherInvalidJson = "not a json at all\n";
            String validJson3 = "{\"f0\":4,\"f1\":\"David\"}\n";

            out.write(validJson1.getBytes());
            out.write(invalidJson.getBytes());
            out.write(validJson2.getBytes());
            out.write(anotherInvalidJson.getBytes());
            out.write(validJson3.getBytes());
        }

        // Read data - should skip malformed lines and return only valid ones
        try (RecordReader<InternalRow> reader =
                format.createReaderFactory(() -> rowType, rowType, new ArrayList<>())
                        .createReader(
                                new FormatReaderContext(
                                        fileIO,
                                        testFile,
                                        fileIO.getFileSize(testFile),
                                        null,
                                        null))) {

            InternalRowSerializer serializer = new InternalRowSerializer(rowType);
            List<InternalRow> result = new ArrayList<>();
            reader.forEachRemaining(
                    row -> {
                        if (row != null) { // ignoreParseErrors returns null for malformed lines
                            result.add(serializer.copy(row));
                        }
                    });

            // Should only have 3 valid rows (Alice, Charlie, David)
            assertThat(result).hasSize(3);
            assertThat(result.get(0).getInt(0)).isEqualTo(1);
            assertThat(result.get(0).getString(1).toString()).isEqualTo("Alice");
            assertThat(result.get(1).getInt(0)).isEqualTo(3);
            assertThat(result.get(1).getString(1).toString()).isEqualTo("Charlie");
            assertThat(result.get(2).getInt(0)).isEqualTo(4);
            assertThat(result.get(2).getString(1).toString()).isEqualTo("David");
        }
    }

    @Test
    public void testIgnoreParseErrorsNullsMalformedBoolean() throws IOException {
        RowType rowType = DataTypes.ROW(DataTypes.INT().notNull(), DataTypes.BOOLEAN());

        Options options = new Options();
        options.set(JsonOptions.JSON_IGNORE_PARSE_ERRORS, true);

        FileFormat format =
                new JsonFileFormat(new FileFormatFactory.FormatContext(options, 1024, 1024));

        Path testFile = new Path(parent, "test_bool_" + UUID.randomUUID() + ".json");
        try (PositionOutputStream out = fileIO.newOutputStream(testFile, false)) {
            out.write("{\"f0\":1,\"f1\":true}\n".getBytes());
            out.write("{\"f0\":2,\"f1\":\"FALSE\"}\n".getBytes());
            out.write("{\"f0\":3,\"f1\":\"maybe\"}\n".getBytes());
            out.write("{\"f0\":4,\"f1\":1}\n".getBytes());
        }

        try (RecordReader<InternalRow> reader =
                format.createReaderFactory(() -> rowType, rowType, new ArrayList<>())
                        .createReader(
                                new FormatReaderContext(
                                        fileIO,
                                        testFile,
                                        fileIO.getFileSize(testFile),
                                        null,
                                        null))) {

            InternalRowSerializer serializer = new InternalRowSerializer(rowType);
            List<InternalRow> result = new ArrayList<>();
            reader.forEachRemaining(row -> result.add(serializer.copy(row)));

            assertThat(result).hasSize(4);
            // Recognized literals parse, case-insensitively.
            assertThat(result.get(0).getBoolean(1)).isTrue();
            assertThat(result.get(1).getBoolean(1)).isFalse();
            // An unrecognized string or a non-boolean number is malformed, so it is
            // nulled like any other bad value instead of silently becoming false.
            assertThat(result.get(2).isNullAt(1)).isTrue();
            assertThat(result.get(3).isNullAt(1)).isTrue();
        }
    }

    @Test
    public void testIgnoreParseErrorsDisabled() throws IOException {
        RowType rowType = DataTypes.ROW(DataTypes.INT().notNull(), DataTypes.STRING());

        Options options = new Options();
        options.set(JsonOptions.JSON_IGNORE_PARSE_ERRORS, false); // Explicitly disable

        FileFormat format =
                new JsonFileFormat(new FileFormatFactory.FormatContext(options, 1024, 1024));

        Path testFile = new Path(parent, "test_no_ignore_errors_" + UUID.randomUUID() + ".json");

        // Write test data with some malformed JSON lines
        try (PositionOutputStream out = fileIO.newOutputStream(testFile, false)) {
            String validJson1 = "{\"f0\":1,\"f1\":\"Alice\"}\n";
            String invalidJson =
                    "{\"f0\":invalid,\"f1\":\"Bob\"\n"; // Missing closing brace and invalid value

            out.write(validJson1.getBytes());
            out.write(invalidJson.getBytes());
        }

        // Read data - should throw exception on malformed JSON
        try (RecordReader<InternalRow> reader =
                format.createReaderFactory(() -> rowType, rowType, new ArrayList<>())
                        .createReader(
                                new FormatReaderContext(
                                        fileIO,
                                        testFile,
                                        fileIO.getFileSize(testFile),
                                        null,
                                        null))) {

            InternalRowSerializer serializer = new InternalRowSerializer(rowType);
            List<InternalRow> result = new ArrayList<>();

            // Should throw IOException when encountering malformed JSON
            assertThrows(
                    IOException.class,
                    () -> {
                        reader.forEachRemaining(row -> result.add(serializer.copy(row)));
                    });

            // Should have read the first valid row before encountering the error
            assertThat(result).hasSize(1);
            assertThat(result.get(0).getInt(0)).isEqualTo(1);
            assertThat(result.get(0).getString(1).toString()).isEqualTo("Alice");
        }
    }

    @Test
    public void testIgnoreParseErrorsWithComplexTypes() throws IOException {
        RowType rowType =
                DataTypes.ROW(
                        DataTypes.INT().notNull(),
                        DataTypes.STRING(),
                        DataTypes.ARRAY(DataTypes.STRING()),
                        DataTypes.MAP(DataTypes.STRING(), DataTypes.INT()));

        Options options = new Options();
        options.set(JsonOptions.JSON_IGNORE_PARSE_ERRORS, true);

        FileFormat format =
                new JsonFileFormat(new FileFormatFactory.FormatContext(options, 1024, 1024));

        Path testFile =
                new Path(parent, "test_complex_ignore_errors_" + UUID.randomUUID() + ".json");

        // Write test data with some malformed JSON lines
        try (PositionOutputStream out = fileIO.newOutputStream(testFile, false)) {
            String validJson1 =
                    "{\"f0\":1,\"f1\":\"Alice\",\"f2\":[\"a\",\"b\"],\"f3\":{\"key1\":1,\"key2\":2}}\n";
            String invalidArrayJson =
                    "{\"f0\":2,\"f1\":\"Bob\",\"f2\":\"not_an_array\",\"f3\":{\"key1\":1}}\n"; // Invalid array
            String validJson2 =
                    "{\"f0\":3,\"f1\":\"Charlie\",\"f2\":[\"c\",\"d\"],\"f3\":{\"key3\":3}}\n";
            String invalidMapJson =
                    "{\"f0\":4,\"f1\":\"David\",\"f2\":[\"e\"],\"f3\":\"not_a_map\"}\n"; // Invalid
            // map

            out.write(validJson1.getBytes());
            out.write(invalidArrayJson.getBytes());
            out.write(validJson2.getBytes());
            out.write(invalidMapJson.getBytes());
        }

        // Read data - should handle type conversion errors gracefully
        try (RecordReader<InternalRow> reader =
                format.createReaderFactory(() -> rowType, rowType, new ArrayList<>())
                        .createReader(
                                new FormatReaderContext(
                                        fileIO,
                                        testFile,
                                        fileIO.getFileSize(testFile),
                                        null,
                                        null))) {

            InternalRowSerializer serializer = new InternalRowSerializer(rowType);
            List<InternalRow> result = new ArrayList<>();
            reader.forEachRemaining(
                    row -> {
                        if (row != null) {
                            result.add(serializer.copy(row));
                        }
                    });

            // Should have valid rows, with null values for failed conversions
            assertThat(result).hasSize(4);

            // First row should be completely valid
            assertThat(result.get(0).getInt(0)).isEqualTo(1);
            assertThat(result.get(0).getString(1).toString()).isEqualTo("Alice");
            assertThat(result.get(0).getArray(2)).isNotNull();
            assertThat(result.get(0).getMap(3)).isNotNull();

            // Second row should have null array due to type mismatch
            assertThat(result.get(1).getInt(0)).isEqualTo(2);
            assertThat(result.get(1).getString(1).toString()).isEqualTo("Bob");
            assertThat(result.get(1).isNullAt(2))
                    .isTrue(); // Array should be null due to conversion error

            // Third row should be completely valid
            assertThat(result.get(2).getInt(0)).isEqualTo(3);
            assertThat(result.get(2).getString(1).toString()).isEqualTo("Charlie");

            // Fourth row should have null map due to type mismatch
            assertThat(result.get(3).getInt(0)).isEqualTo(4);
            assertThat(result.get(3).getString(1).toString()).isEqualTo("David");
            assertThat(result.get(3).isNullAt(3))
                    .isTrue(); // Map should be null due to conversion error
        }
    }

    @Test
    public void testMapNullKeyModeFailWithWriteRead() throws IOException {
        RowType rowType =
                DataTypes.ROW(
                        DataTypes.INT().notNull(),
                        DataTypes.MAP(DataTypes.STRING(), DataTypes.INT()));
        Options options = new Options();
        options.set(JsonOptions.JSON_MAP_NULL_KEY_MODE, JsonOptions.MapNullKeyMode.FAIL);
        List<InternalRow> testData =
                Arrays.asList(GenericRow.of(1, new GenericMap(createTestMap(null, 1, "key", 2))));

        assertThatThrownBy(() -> writeThenRead(options, rowType, testData, "test_fail_mode"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("json.map-null-key-mode")
                .hasMessageContaining("FAIL");
    }

    @Test
    public void testMapNullKeyModeDropWithWriteRead() throws IOException {
        RowType rowType =
                DataTypes.ROW(
                        DataTypes.INT().notNull(),
                        DataTypes.MAP(DataTypes.STRING(), DataTypes.INT()));

        Options options = new Options();
        options.set(JsonOptions.JSON_MAP_NULL_KEY_MODE, JsonOptions.MapNullKeyMode.DROP);
        List<InternalRow> testData =
                Arrays.asList(
                        GenericRow.of(1, new GenericMap(createTestMap(null, 1, "remaining", 2))));

        List<InternalRow> result = writeThenRead(options, rowType, testData, "test_drop_mode");

        assertThat(result).hasSize(1);
        InternalMap map = result.get(0).getMap(1);
        assertThat(map.size()).isEqualTo(1);
        assertThat(map.valueArray().getInt(findMapKey(map, "remaining"))).isEqualTo(2);
    }

    @Test
    public void testDifferentMapNullKeyLiteralsWithWriteRead() throws IOException {
        RowType rowType =
                DataTypes.ROW(
                        DataTypes.INT().notNull(),
                        DataTypes.MAP(DataTypes.STRING(), DataTypes.STRING()));

        String[] literals = {"EMPTY", "MISSING", "UNDEFINED", "NULL_VALUE"};

        List<InternalRow> testData =
                Arrays.asList(
                        GenericRow.of(
                                1,
                                new GenericMap(createTestMap(null, "missing", "name", "Alice"))));

        for (String literal : literals) {
            Options options = new Options();
            options.set(JsonOptions.JSON_MAP_NULL_KEY_MODE, JsonOptions.MapNullKeyMode.LITERAL);
            options.set(JsonOptions.JSON_MAP_NULL_KEY_LITERAL, literal);

            List<InternalRow> result =
                    writeThenRead(options, rowType, testData, "test_literal_" + literal);

            assertThat(result).hasSize(1);
            InternalMap map = result.get(0).getMap(1);
            assertThat(map.size()).isEqualTo(2);
            assertThat(map.valueArray().getString(findMapKey(map, literal)).toString())
                    .isEqualTo("missing");
            assertThat(map.valueArray().getString(findMapKey(map, "name")).toString())
                    .isEqualTo("Alice");
        }
    }

    @Test
    public void testMapNullKeyLiteralInNestedMap() throws IOException {
        RowType rowType =
                DataTypes.ROW(
                        DataTypes.MAP(
                                DataTypes.STRING(),
                                DataTypes.MAP(DataTypes.STRING(), DataTypes.INT())));
        Options options = new Options();
        options.set(JsonOptions.JSON_MAP_NULL_KEY_MODE, JsonOptions.MapNullKeyMode.LITERAL);
        options.set(JsonOptions.JSON_MAP_NULL_KEY_LITERAL, "null-key");
        GenericMap nestedMap = new GenericMap(createTestMap(null, 1, "key", 2));
        List<InternalRow> testData =
                Arrays.asList(GenericRow.of(new GenericMap(createTestMap("outer", nestedMap))));

        List<InternalRow> result = writeThenRead(options, rowType, testData, "test_nested_literal");

        InternalMap outerMap = result.get(0).getMap(0);
        InternalMap innerMap = outerMap.valueArray().getMap(findMapKey(outerMap, "outer"));
        assertThat(innerMap.size()).isEqualTo(2);
        assertThat(innerMap.valueArray().getInt(findMapKey(innerMap, "null-key"))).isEqualTo(1);
        assertThat(innerMap.valueArray().getInt(findMapKey(innerMap, "key"))).isEqualTo(2);
    }

    @Test
    public void testMapNullKeySerializedOutput() throws IOException {
        RowType rowType = DataTypes.ROW(DataTypes.MAP(DataTypes.STRING(), DataTypes.INT()));
        InternalRow row = GenericRow.of(new GenericMap(createTestMap(null, 1, "key", 2)));

        Options dropOptions = new Options();
        dropOptions.set(JsonOptions.JSON_MAP_NULL_KEY_MODE, JsonOptions.MapNullKeyMode.DROP);
        assertThat(writeToJson(dropOptions, rowType, row, "test_drop_output"))
                .isEqualTo("{\"f0\":{\"key\":\"2\"}}\n");

        Options defaultLiteralOptions = new Options();
        defaultLiteralOptions.set(
                JsonOptions.JSON_MAP_NULL_KEY_MODE, JsonOptions.MapNullKeyMode.LITERAL);
        assertThat(writeToJson(defaultLiteralOptions, rowType, row, "test_default_literal_output"))
                .isEqualTo("{\"f0\":{\"null\":\"1\",\"key\":\"2\"}}\n");

        Options customLiteralOptions = new Options();
        customLiteralOptions.set(
                JsonOptions.JSON_MAP_NULL_KEY_MODE, JsonOptions.MapNullKeyMode.LITERAL);
        customLiteralOptions.set(JsonOptions.JSON_MAP_NULL_KEY_LITERAL, "missing");
        assertThat(writeToJson(customLiteralOptions, rowType, row, "test_custom_literal_output"))
                .isEqualTo("{\"f0\":{\"missing\":\"1\",\"key\":\"2\"}}\n");
    }

    @Test
    public void testMapNullKeyLiteralCollisionUsesLastEntry() throws IOException {
        RowType rowType = DataTypes.ROW(DataTypes.MAP(DataTypes.STRING(), DataTypes.INT()));
        Options options = new Options();
        options.set(JsonOptions.JSON_MAP_NULL_KEY_MODE, JsonOptions.MapNullKeyMode.LITERAL);
        options.set(JsonOptions.JSON_MAP_NULL_KEY_LITERAL, "key");

        InternalRow realKeyLast = GenericRow.of(new GenericMap(createTestMap(null, 1, "key", 2)));
        assertThat(writeToJson(options, rowType, realKeyLast, "test_real_key_last"))
                .isEqualTo("{\"f0\":{\"key\":\"2\"}}\n");

        InternalRow nullKeyLast = GenericRow.of(new GenericMap(createTestMap("key", 2, null, 1)));
        assertThat(writeToJson(options, rowType, nullKeyLast, "test_null_key_last"))
                .isEqualTo("{\"f0\":{\"key\":\"1\"}}\n");
    }

    @Test
    public void testMapNullKeyLiteralMustMatchKeyType() {
        RowType rowType = DataTypes.ROW(DataTypes.MAP(DataTypes.INT(), DataTypes.INT()));
        Options options = new Options();
        options.set(JsonOptions.JSON_MAP_NULL_KEY_MODE, JsonOptions.MapNullKeyMode.LITERAL);
        java.util.Map<Integer, Integer> map = new java.util.LinkedHashMap<>();
        map.put(null, 1);
        List<InternalRow> testData = Arrays.asList(GenericRow.of(new GenericMap(map)));

        assertThatThrownBy(
                        () ->
                                writeThenRead(
                                        options, rowType, testData, "test_invalid_literal_type"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("json.map-null-key-literal")
                .hasMessageContaining("INT");
    }

    @Test
    public void testMapNullKeyLiteralWithNonStringKeyType() throws IOException {
        RowType rowType = DataTypes.ROW(DataTypes.MAP(DataTypes.INT(), DataTypes.INT()));
        Options options = new Options();
        options.set(JsonOptions.JSON_MAP_NULL_KEY_MODE, JsonOptions.MapNullKeyMode.LITERAL);
        options.set(JsonOptions.JSON_MAP_NULL_KEY_LITERAL, "0");
        java.util.Map<Integer, Integer> map = new java.util.LinkedHashMap<>();
        map.put(null, 1);
        map.put(2, 2);

        List<InternalRow> result =
                writeThenRead(
                        options,
                        rowType,
                        Arrays.asList(GenericRow.of(new GenericMap(map))),
                        "test_integer_literal");

        InternalMap resultMap = result.get(0).getMap(0);
        java.util.Map<Integer, Integer> actual = new java.util.HashMap<>();
        for (int i = 0; i < resultMap.size(); i++) {
            actual.put(resultMap.keyArray().getInt(i), resultMap.valueArray().getInt(i));
        }
        assertThat(actual).containsEntry(0, 1).containsEntry(2, 2).hasSize(2);
    }

    @Test
    public void testWithCustomLineDelimiters() throws IOException {
        RowType rowType =
                DataTypes.ROW(
                        DataTypes.INT().notNull(),
                        DataTypes.STRING(),
                        DataTypes.MAP(DataTypes.STRING(), DataTypes.STRING()));

        String[] delimiters = {"\n", "\r", "\r\n", "||", "###", "@@", "\t", "::"};

        // Create test data once (reused for all delimiters)
        List<InternalRow> testData =
                Arrays.asList(
                        GenericRow.of(
                                1,
                                BinaryString.fromString("first"),
                                new GenericMap(createTestMap("name", "Alice", "role", "admin"))),
                        GenericRow.of(
                                2,
                                BinaryString.fromString("second"),
                                new GenericMap(createTestMap("name", "Bob", "role", "user"))));

        for (String delimiter : delimiters) {
            Options options = new Options();
            options.set(JsonOptions.LINE_DELIMITER, delimiter);
            options.set(JsonOptions.JSON_MAP_NULL_KEY_MODE, JsonOptions.MapNullKeyMode.LITERAL);
            options.set(JsonOptions.JSON_MAP_NULL_KEY_LITERAL, "NULL");

            List<InternalRow> result =
                    writeThenRead(options, rowType, testData, "test_delim_" + delimiter.hashCode());

            // Verify results
            assertThat(result).hasSize(2);

            // Verify first row
            assertThat(result.get(0).getInt(0)).isEqualTo(1);
            assertThat(result.get(0).getString(1).toString()).isEqualTo("first");
            assertThat(result.get(0).getMap(2).size()).isEqualTo(2);

            // Verify second row
            assertThat(result.get(1).getInt(0)).isEqualTo(2);
            assertThat(result.get(1).getString(1).toString()).isEqualTo("second");
            assertThat(result.get(1).getMap(2).size()).isEqualTo(2);
        }
    }

    @Test
    public void testJsonLineDelimiterFallbackKey() throws IOException {
        RowType rowType = DataTypes.ROW(DataTypes.INT().notNull(), DataTypes.STRING());

        Options options = new Options();
        options.set("lineSep", "|");

        assertThat(options.get(JsonOptions.LINE_DELIMITER)).isEqualTo("|");

        // the writer uses the delimiter given by the fallback key
        String json =
                writeToJson(
                        options,
                        rowType,
                        GenericRow.of(1, BinaryString.fromString("Alice")),
                        "test_line_sep");
        assertThat(json).endsWith("|").doesNotContain("\n");

        // the reader splits a '|' delimited file into rows
        Path testFile = new Path(parent, "test_line_sep_read_" + UUID.randomUUID() + ".json");
        try (PositionOutputStream out = fileIO.newOutputStream(testFile, false)) {
            out.write(
                    "{\"f0\":1,\"f1\":\"Alice\"}|{\"f0\":2,\"f1\":\"Bob\"}|"
                            .getBytes(StandardCharsets.UTF_8));
        }
        FileFormat format =
                new JsonFileFormat(new FileFormatFactory.FormatContext(options, 1024, 1024));
        List<InternalRow> result = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                format.createReaderFactory(() -> rowType, rowType, new ArrayList<>())
                        .createReader(
                                new FormatReaderContext(
                                        fileIO,
                                        testFile,
                                        fileIO.getFileSize(testFile),
                                        null,
                                        null))) {
            InternalRowSerializer serializer = new InternalRowSerializer(rowType);
            reader.forEachRemaining(row -> result.add(serializer.copy(row)));
        }
        assertThat(result).hasSize(2);
        assertThat(result.get(0).getInt(0)).isEqualTo(1);
        assertThat(result.get(0).getString(1).toString()).isEqualTo("Alice");
        assertThat(result.get(1).getInt(0)).isEqualTo(2);
        assertThat(result.get(1).getString(1).toString()).isEqualTo("Bob");

        List<InternalRow> roundTrip =
                writeThenRead(
                        options,
                        rowType,
                        Arrays.asList(
                                GenericRow.of(1, BinaryString.fromString("Alice")),
                                GenericRow.of(2, BinaryString.fromString("Bob"))),
                        "test_line_sep_round_trip");
        assertThat(roundTrip).hasSize(2);
        assertThat(roundTrip.get(0).getString(1).toString()).isEqualTo("Alice");
        assertThat(roundTrip.get(1).getString(1).toString()).isEqualTo("Bob");
    }

    @Test
    public void testVectorTypeReadWrite() throws IOException {
        RowType rowType = DataTypes.ROW(DataTypes.INT(), DataTypes.VECTOR(3, DataTypes.FLOAT()));

        float[] values = new float[] {1.0f, 2.0f, 3.0f};
        List<InternalRow> testData =
                Arrays.asList(GenericRow.of(1, BinaryVector.fromPrimitiveArray(values)));

        List<InternalRow> result = writeThenRead(new Options(), rowType, testData, "test_vector");

        assertThat(result).hasSize(1);
        assertThat(result.get(0).getInt(0)).isEqualTo(1);
        assertThat(result.get(0).getVector(1).toFloatArray()).isEqualTo(values);
    }

    @ParameterizedTest
    @ValueSource(strings = {"1000.00", "\"999.995\""})
    public void testDecimalOverflowFailsByDefault(String value) {
        RowType rowType = DataTypes.ROW(DataTypes.DECIMAL(5, 2));

        assertThatThrownBy(() -> readRawJson(rowType, "{\"f0\":" + value + "}"))
                .isInstanceOf(IOException.class)
                .hasRootCauseInstanceOf(IllegalArgumentException.class);
    }

    @Test
    public void testDecimalMapKeyOverflowFailsByDefault() {
        RowType rowType = DataTypes.ROW(DataTypes.MAP(DataTypes.DECIMAL(5, 2), DataTypes.INT()));

        assertThatThrownBy(() -> readRawJson(rowType, "{\"f0\":{\"1000.00\":1}}"))
                .isInstanceOf(IOException.class)
                .hasRootCauseInstanceOf(IllegalArgumentException.class);
    }

    @Test
    public void testIgnoreDecimalOverflow() throws IOException {
        DataType decimal = DataTypes.DECIMAL(5, 2);
        RowType rowType = DataTypes.ROW(decimal, DataTypes.MAP(decimal, DataTypes.INT()));
        Options options = new Options();
        options.set(JsonOptions.JSON_IGNORE_PARSE_ERRORS, true);
        String json = "{\"f0\":1000.00,\"f1\":{\"1000.00\":1,\"12.34\":2}}\n{\"f0\":999.99}";

        List<InternalRow> rows = readRawJson(rowType, json, options);

        assertThat(rows).hasSize(2);
        assertThat(rows.get(0).isNullAt(0)).isTrue();
        InternalMap map = rows.get(0).getMap(1);
        assertThat(map.size()).isEqualTo(1);
        assertThat(map.keyArray().getDecimal(0, 5, 2).toBigDecimal())
                .isEqualTo(new BigDecimal("12.34"));
        assertThat(map.valueArray().getInt(0)).isEqualTo(2);
        assertThat(rows.get(1).getDecimal(0, 5, 2).toBigDecimal())
                .isEqualTo(new BigDecimal("999.99"));
    }

    @Test
    public void testReadNullAndRoundedDecimal() throws IOException {
        RowType rowType = DataTypes.ROW(DataTypes.DECIMAL(5, 2), DataTypes.DECIMAL(5, 2));

        InternalRow row = readRawJson(rowType, "{\"f0\":null,\"f1\":999.994}").get(0);

        assertThat(row.isNullAt(0)).isTrue();
        assertThat(row.getDecimal(1, 5, 2).toBigDecimal()).isEqualTo(new BigDecimal("999.99"));
    }

    @Test
    public void testReadNumericDecimalKeepsPrecision() throws IOException {
        // DECIMAL maps to a JSON number, but Paimon's own writer emits DECIMAL as a string, so
        // numeric literals only come from external writers.
        RowType rowType =
                RowType.of(
                        new DataType[] {
                            DataTypes.DECIMAL(20, 2),
                            DataTypes.DECIMAL(38, 18),
                            DataTypes.ARRAY(DataTypes.DECIMAL(20, 2)),
                            DataTypes.MAP(DataTypes.STRING(), DataTypes.DECIMAL(20, 2)),
                            DataTypes.ROW(DataTypes.FIELD(0, "d", DataTypes.DECIMAL(20, 2)))
                        },
                        new String[] {"d1", "d2", "arr", "m", "r"});
        String json =
                "{\"d1\":12345678901234567.89,\"d2\":123456789.123456789,"
                        + "\"arr\":[12345678901234567.89],\"m\":{\"k\":12345678901234567.89},"
                        + "\"r\":{\"d\":12345678901234567.89}}";

        List<InternalRow> result = readRawJson(rowType, json);

        assertThat(result).hasSize(1);
        InternalRow row = result.get(0);
        BigDecimal expected = new BigDecimal("12345678901234567.89");
        assertThat(row.getDecimal(0, 20, 2).toBigDecimal()).isEqualTo(expected);
        assertThat(row.getDecimal(1, 38, 18).toBigDecimal())
                .isEqualTo(new BigDecimal("123456789.123456789").setScale(18));
        assertThat(row.getArray(2).getDecimal(0, 20, 2).toBigDecimal()).isEqualTo(expected);
        assertThat(row.getMap(3).valueArray().getDecimal(0, 20, 2).toBigDecimal())
                .isEqualTo(expected);
        assertThat(row.getRow(4, 1).getDecimal(0, 20, 2).toBigDecimal()).isEqualTo(expected);
    }

    @Test
    public void testReadNumericNonDecimalFieldsInDecimalRowUnchanged() throws IOException {
        RowType rowType =
                RowType.of(
                        new DataType[] {
                            DataTypes.DECIMAL(20, 2),
                            DataTypes.STRING(),
                            DataTypes.STRING(),
                            DataTypes.DOUBLE()
                        },
                        new String[] {"d", "s1", "s2", "dbl"});
        String json = "{\"d\":1.5,\"s1\":1e20,\"s2\":1000.0,\"dbl\":1000.0}";

        List<InternalRow> result = readRawJson(rowType, json);

        assertThat(result).hasSize(1);
        InternalRow row = result.get(0);
        assertThat(row.getDecimal(0, 20, 2).toBigDecimal()).isEqualTo(new BigDecimal("1.50"));
        assertThat(row.getString(1).toString()).isEqualTo("1.0E20");
        assertThat(row.getString(2).toString()).isEqualTo("1000.0");
        assertThat(row.getDouble(3)).isEqualTo(1000.0d);
    }

    @Test
    public void testReadNegativeZeroDoubleWithoutDecimal() throws IOException {
        RowType rowType =
                RowType.of(
                        new DataType[] {DataTypes.DOUBLE(), DataTypes.STRING()},
                        new String[] {"dbl", "s"});

        List<InternalRow> result = readRawJson(rowType, "{\"dbl\":-0.0,\"s\":-0.0}");

        assertThat(result).hasSize(1);
        assertThat(Double.doubleToRawLongBits(result.get(0).getDouble(0)))
                .isEqualTo(Double.doubleToRawLongBits(-0.0d));
        assertThat(result.get(0).getString(1).toString()).isEqualTo("-0.0");
    }

    @Override
    public boolean supportDataFileWithoutExtension() {
        return true;
    }

    /** Creates a test map with BinaryString keys from String key-value pairs. */
    private java.util.Map<BinaryString, Object> createTestMap(Object... keyValuePairs) {
        if (keyValuePairs.length % 2 != 0) {
            throw new IllegalArgumentException("Key-value pairs must be even number of arguments");
        }

        java.util.Map<BinaryString, Object> map = new java.util.LinkedHashMap<>();
        for (int i = 0; i < keyValuePairs.length; i += 2) {
            String key = (String) keyValuePairs[i];
            Object value = keyValuePairs[i + 1];
            if (value instanceof String) {
                map.put(
                        key == null ? null : BinaryString.fromString(key),
                        BinaryString.fromString((String) value));
            } else {
                map.put(key == null ? null : BinaryString.fromString(key), value);
            }
        }
        return map;
    }

    private int findMapKey(InternalMap map, String key) {
        for (int i = 0; i < map.size(); i++) {
            if (map.keyArray().getString(i).toString().equals(key)) {
                return i;
            }
        }
        throw new AssertionError("Map key not found: " + key);
    }

    private String writeToJson(Options options, RowType rowType, InternalRow row, String testPrefix)
            throws IOException {
        FileFormat format =
                new JsonFileFormat(new FileFormatFactory.FormatContext(options, 1024, 1024));
        Path testFile = new Path(parent, testPrefix + "_" + UUID.randomUUID() + ".json");
        try (PositionOutputStream out = fileIO.newOutputStream(testFile, false);
                FormatWriter writer = format.createWriterFactory(rowType).create(out, "none")) {
            writer.addElement(row);
        }
        return new String(Files.readAllBytes(Paths.get(testFile.toUri())), StandardCharsets.UTF_8);
    }

    private List<InternalRow> readRawJson(RowType rowType, String jsonLine) throws IOException {
        return readRawJson(rowType, jsonLine, new Options());
    }

    private List<InternalRow> readRawJson(RowType rowType, String jsonLine, Options options)
            throws IOException {
        FileFormat format =
                new JsonFileFormat(new FileFormatFactory.FormatContext(options, 1024, 1024));
        Path testFile = new Path(parent, "raw_json_" + UUID.randomUUID() + ".json");
        try (PositionOutputStream out = fileIO.newOutputStream(testFile, false)) {
            out.write((jsonLine + "\n").getBytes(StandardCharsets.UTF_8));
        }
        try (RecordReader<InternalRow> reader =
                format.createReaderFactory(() -> rowType, rowType, new ArrayList<>())
                        .createReader(
                                new FormatReaderContext(
                                        fileIO,
                                        testFile,
                                        fileIO.getFileSize(testFile),
                                        null,
                                        null))) {
            InternalRowSerializer serializer = new InternalRowSerializer(rowType);
            List<InternalRow> result = new ArrayList<>();
            reader.forEachRemaining(row -> result.add(serializer.copy(row)));
            return result;
        }
    }

    private List<InternalRow> writeThenRead(
            Options options, RowType rowType, List<InternalRow> testData, String testPrefix)
            throws IOException {
        FileFormat format =
                new JsonFileFormat(new FileFormatFactory.FormatContext(options, 1024, 1024));
        Path testFile = new Path(parent, testPrefix + "_" + UUID.randomUUID() + ".json");
        FormatWriterFactory writerFactory = format.createWriterFactory(rowType);
        try (PositionOutputStream out = fileIO.newOutputStream(testFile, false);
                FormatWriter writer = writerFactory.create(out, "none")) {
            for (InternalRow row : testData) {
                writer.addElement(row);
            }
        }
        try (RecordReader<InternalRow> reader =
                format.createReaderFactory(() -> rowType, rowType, new ArrayList<>())
                        .createReader(
                                new FormatReaderContext(
                                        fileIO,
                                        testFile,
                                        fileIO.getFileSize(testFile),
                                        null,
                                        null))) {

            InternalRowSerializer serializer = new InternalRowSerializer(rowType);
            List<InternalRow> result = new ArrayList<>();
            reader.forEachRemaining(row -> result.add(serializer.copy(row)));
            return result;
        }
    }
}
