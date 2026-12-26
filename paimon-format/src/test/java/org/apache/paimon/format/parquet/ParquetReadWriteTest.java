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

package org.apache.paimon.format.parquet;

import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.BinaryVector;
import org.apache.paimon.data.Decimal;
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericMap;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalMap;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.InternalVector;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.data.columnar.ColumnarRow;
import org.apache.paimon.data.serializer.InternalRowSerializer;
import org.apache.paimon.format.FormatReaderContext;
import org.apache.paimon.format.FormatWriter;
import org.apache.paimon.format.parquet.reader.ParquetColumnVector;
import org.apache.paimon.format.parquet.writer.RowDataParquetBuilder;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.io.cache.FileReadCache;
import org.apache.paimon.options.Options;
import org.apache.paimon.predicate.FieldRef;
import org.apache.paimon.predicate.NestedFieldTransform;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.reader.ReadBatchSizer;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.BigIntType;
import org.apache.paimon.types.BinaryType;
import org.apache.paimon.types.BooleanType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.DecimalType;
import org.apache.paimon.types.DoubleType;
import org.apache.paimon.types.FloatType;
import org.apache.paimon.types.IntType;
import org.apache.paimon.types.MapType;
import org.apache.paimon.types.MultisetType;
import org.apache.paimon.types.RowType;
import org.apache.paimon.types.SmallIntType;
import org.apache.paimon.types.TimestampType;
import org.apache.paimon.types.TinyIntType;
import org.apache.paimon.types.VarBinaryType;
import org.apache.paimon.types.VarCharType;

import org.apache.hadoop.conf.Configuration;
import org.apache.parquet.crypto.ColumnEncryptionProperties;
import org.apache.parquet.crypto.FileEncryptionProperties;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetFileWriter;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.metadata.ColumnPath;
import org.apache.parquet.hadoop.util.HadoopOutputFile;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.ConversionPatterns;
import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.Type;
import org.apache.parquet.schema.Types;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import javax.crypto.KeyGenerator;

import java.io.File;
import java.io.IOException;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import static org.apache.paimon.format.parquet.ParquetSchemaConverter.computeMinBytesForDecimalPrecision;
import static org.apache.paimon.utils.ReflectionUtils.getPrivateFieldValue;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT32;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT64;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Test for {@link ParquetReaderFactory}. */
public class ParquetReadWriteTest {

    private static final LocalDateTime BASE_TIME = LocalDateTime.now();

    private static final RowType ROW_TYPE =
            RowType.builder()
                    .fields(
                            new VarCharType(VarCharType.MAX_LENGTH),
                            new BooleanType(),
                            new TinyIntType(),
                            new SmallIntType(),
                            new IntType(),
                            new BigIntType(),
                            new FloatType(),
                            new DoubleType(),
                            new TimestampType(3),
                            new TimestampType(6),
                            new TimestampType(9),
                            new DecimalType(5, 0),
                            new DecimalType(15, 2),
                            new DecimalType(20, 0),
                            new DecimalType(5, 0),
                            new DecimalType(15, 0),
                            new DecimalType(20, 0),
                            new ArrayType(new VarCharType(VarCharType.MAX_LENGTH)),
                            new ArrayType(new BooleanType()),
                            new ArrayType(new TinyIntType()),
                            new ArrayType(new SmallIntType()),
                            new ArrayType(new IntType()),
                            new ArrayType(new BigIntType()),
                            new ArrayType(new FloatType()),
                            new ArrayType(new DoubleType()),
                            new ArrayType(new TimestampType(9)),
                            new ArrayType(new DecimalType(5, 0)),
                            new ArrayType(new DecimalType(15, 0)),
                            new ArrayType(new DecimalType(20, 0)),
                            new ArrayType(new DecimalType(5, 0)),
                            new ArrayType(new DecimalType(15, 0)),
                            new ArrayType(new DecimalType(20, 0)),
                            new MapType(
                                    new VarCharType(VarCharType.MAX_LENGTH),
                                    new VarCharType(VarCharType.MAX_LENGTH)),
                            new MapType(new IntType(), new BooleanType()),
                            new MultisetType(new VarCharType(VarCharType.MAX_LENGTH)),
                            RowType.builder()
                                    .fields(new VarCharType(VarCharType.MAX_LENGTH), new IntType())
                                    .build(),
                            new MapType(
                                    new TimestampType(6), new VarCharType(VarCharType.MAX_LENGTH)))
                    .build();

    private static final RowType DECIMAL_TYPE =
            RowType.builder()
                    .fields(
                            new DecimalType(3, 2),
                            new DecimalType(6, 2),
                            new DecimalType(9, 2),
                            new DecimalType(12, 2),
                            new DecimalType(32, 2))
                    .build();

    private static final RowType NESTED_ARRAY_MAP_TYPE =
            RowType.of(
                    new IntType(),
                    new ArrayType(true, new IntType()),
                    new ArrayType(true, new ArrayType(true, new IntType())),
                    new ArrayType(
                            true,
                            new MapType(
                                    true,
                                    new VarCharType(VarCharType.MAX_LENGTH),
                                    new VarCharType(VarCharType.MAX_LENGTH))),
                    new ArrayType(true, RowType.builder().field("a", new IntType()).build()),
                    RowType.of(
                            new IntType(),
                            new ArrayType(
                                    true,
                                    RowType.builder()
                                            .field(
                                                    "b",
                                                    new ArrayType(
                                                            true,
                                                            new ArrayType(true, new IntType())))
                                            .field("c", new IntType())
                                            .build())),
                    RowType.of(
                            new ArrayType(RowType.of(new VarCharType(255))),
                            RowType.of(new IntType()),
                            new VarCharType(255)));

    @TempDir public File folder;

    public static Collection<Integer> parameters() {
        return Arrays.asList(10, 1000);
    }

    @Test
    void testMissingNestedFieldPreservesStructNullability() throws IOException {
        RowType writeType =
                RowType.builder()
                        .field("id", new BigIntType())
                        .field("s", RowType.builder().field("a", new BigIntType()).build())
                        .field(
                                "map_s",
                                RowType.builder()
                                        .field("m", new MapType(new BooleanType(), new IntType()))
                                        .build())
                        .field("partial_s", RowType.builder().field("a", new BigIntType()).build())
                        .build();
        List<InternalRow> records =
                Arrays.asList(
                        GenericRow.of(
                                1L,
                                GenericRow.of(10L),
                                GenericRow.of(new GenericMap(Collections.singletonMap(true, 10))),
                                GenericRow.of(20L)),
                        GenericRow.of(2L, null, null, null));
        Path path = createTempParquetFileByPaimon(folder, records, 10_000, writeType);

        RowType readType =
                RowType.builder()
                        .field("id", new BigIntType())
                        .field("s", RowType.builder().field("b", new BigIntType()).build())
                        .field("map_s", RowType.builder().field("b", new BigIntType()).build())
                        .field(
                                "partial_s",
                                RowType.builder()
                                        .field("a", new BigIntType())
                                        .field("b", new BigIntType())
                                        .build())
                        .build();
        ParquetReaderFactory factory =
                new ParquetReaderFactory(new Options(), readType, 1024, null);
        LocalFileIO fileIO = new LocalFileIO();
        InternalRowSerializer serializer = new InternalRowSerializer(readType);
        List<InternalRow> results = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                factory.createReader(
                        new FormatReaderContext(
                                fileIO, path, fileIO.getFileSize(path), null, null))) {
            reader.forEachRemaining(row -> results.add(serializer.copy(row)));
        }

        assertThat(results).hasSize(2);
        assertThat(results.get(0).getLong(0)).isEqualTo(1L);
        assertThat(results.get(0).isNullAt(1)).isFalse();
        assertThat(results.get(0).getRow(1, 1).isNullAt(0)).isTrue();
        assertThat(results.get(0).isNullAt(2)).isFalse();
        assertThat(results.get(0).getRow(2, 1).isNullAt(0)).isTrue();
        assertThat(results.get(0).isNullAt(3)).isFalse();
        assertThat(results.get(0).getRow(3, 2).getLong(0)).isEqualTo(20L);
        assertThat(results.get(0).getRow(3, 2).isNullAt(1)).isTrue();
        assertThat(results.get(1).getLong(0)).isEqualTo(2L);
        assertThat(results.get(1).isNullAt(1)).isTrue();
        assertThat(results.get(1).isNullAt(2)).isTrue();
        assertThat(results.get(1).isNullAt(3)).isTrue();
    }

    @Test
    void testDynamicReadBatchSize() throws IOException {
        List<InternalRow> records = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            records.add(newRow(i));
        }
        Path path = createTempParquetFileByPaimon(folder, records, 10_000, ROW_TYPE);

        ParquetReaderFactory factory =
                new ParquetReaderFactory(
                        new Options(),
                        RowType.builder().field("f4", new IntType()).build(),
                        4,
                        null);
        ReadBatchSizer sizer = new ReadBatchSizer();
        sizer.setBatchSize(5);
        LocalFileIO fileIO = new LocalFileIO();
        try (RecordReader<InternalRow> reader =
                factory.createReader(
                        new FormatReaderContext(
                                fileIO, path, fileIO.getFileSize(path), null, sizer))) {
            BatchResult firstBatch = readIntBatch(reader);
            assertThat(firstBatch.values).containsExactly(0, 1, 2, 3, 4);
            assertThat(firstBatch.capacity).isEqualTo(5);

            sizer.setBatchSize(3);
            sizer.setBatchSize(2);
            BatchResult secondBatch = readIntBatch(reader);
            assertThat(secondBatch.values).containsExactly(5, 6);
            assertThat(secondBatch.capacity).isEqualTo(2);

            sizer.setBatchSize(8);
            BatchResult thirdBatch = readIntBatch(reader);
            assertThat(thirdBatch.values).containsExactly(7, 8, 9, 10, 11, 12, 13, 14);
            assertThat(thirdBatch.capacity).isEqualTo(8);

            sizer.clearBatchSize();
            BatchResult defaultBatch = readIntBatch(reader);
            assertThat(defaultBatch.values).containsExactly(15, 16, 17, 18);
            assertThat(defaultBatch.capacity).isEqualTo(4);
        }
    }

    @Test
    void testDynamicReadBatchSizeForNestedTypes() throws Exception {
        List<InternalRow> records = prepareNestedData(20);
        Path path = createTempParquetFileByPaimon(folder, records, 10, NESTED_ARRAY_MAP_TYPE);
        ParquetReaderFactory factory =
                new ParquetReaderFactory(new Options(), NESTED_ARRAY_MAP_TYPE, 4, null);
        ReadBatchSizer sizer = new ReadBatchSizer();
        sizer.setBatchSize(5);
        InternalRowSerializer serializer = new InternalRowSerializer(NESTED_ARRAY_MAP_TYPE);
        List<InternalRow> results = new ArrayList<>();
        LocalFileIO fileIO = new LocalFileIO();

        try (RecordReader<InternalRow> reader =
                factory.createReader(
                        new FormatReaderContext(
                                fileIO, path, fileIO.getFileSize(path), null, sizer))) {
            assertThat(readNestedBatch(reader, serializer, results)).isEqualTo(5);
            assertArrayLevelReuse(reader);

            sizer.setBatchSize(2);
            assertThat(readNestedBatch(reader, serializer, results)).isEqualTo(2);
            assertArrayLevelReuse(reader);

            sizer.setBatchSize(8);
            assertThat(readNestedBatch(reader, serializer, results)).isEqualTo(8);
            assertThat(readNestedBatch(reader, serializer, results)).isEqualTo(8);
        }

        compareNestedRow(records, results);
        assertThat(results).extracting(row -> row.getArray(1).size()).containsOnly(2);
        assertThat(results).extracting(row -> row.getArray(2).size()).containsOnly(4);
    }

    @Test
    void testStaticReadBatchSizeKeepsConfiguredVectorCapacity() throws IOException {
        List<InternalRow> records = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            records.add(newRow(i));
        }
        Path path = createTempParquetFileByPaimon(folder, records, 10_000, ROW_TYPE);
        ParquetReaderFactory factory =
                new ParquetReaderFactory(
                        new Options(),
                        RowType.builder().field("f4", new IntType()).build(),
                        4,
                        null);
        LocalFileIO fileIO = new LocalFileIO();

        try (RecordReader<InternalRow> reader =
                factory.createReader(
                        new FormatReaderContext(
                                fileIO, path, fileIO.getFileSize(path), null, null))) {
            BatchResult batch = readIntBatch(reader);
            assertThat(batch.values).containsExactly(0, 1, 2, 3);
            assertThat(batch.capacity).isEqualTo(4);
        }
    }

    private static BatchResult readIntBatch(RecordReader<InternalRow> reader) throws IOException {
        RecordReader.RecordIterator<InternalRow> batch = reader.readBatch();
        assertThat(batch).isNotNull();
        List<Integer> values = new ArrayList<>();
        int capacity = -1;
        InternalRow row;
        while ((row = batch.next()) != null) {
            if (capacity < 0) {
                capacity = ((ColumnarRow) row).batch().columns[0].getCapacity();
            }
            values.add(row.getInt(0));
        }
        batch.releaseBatch();
        return new BatchResult(values, capacity);
    }

    private static int readNestedBatch(
            RecordReader<InternalRow> reader,
            InternalRowSerializer serializer,
            List<InternalRow> results)
            throws IOException {
        RecordReader.RecordIterator<InternalRow> batch = reader.readBatch();
        assertThat(batch).isNotNull();
        int capacity = -1;
        InternalRow row;
        while ((row = batch.next()) != null) {
            if (capacity < 0) {
                capacity = ((ColumnarRow) row).batch().columns[0].getCapacity();
            }
            results.add(serializer.copy(row));
        }
        batch.releaseBatch();
        return capacity;
    }

    private static void assertArrayLevelReuse(RecordReader<InternalRow> reader) throws Exception {
        // ARRAY<INT> and ARRAY<ARRAY<INT>> share levels. ARRAY<MAP> and ARRAY<ROW> do not.
        ParquetColumnVector[] columns = getPrivateFieldValue(reader, "columnVectors");
        for (String field : Arrays.asList("repetitionLevels", "definitionLevels")) {
            Object levels = getPrivateFieldValue(columns[1], field);
            assertThat(levels)
                    .as(field)
                    .isNotNull()
                    .isSameAs(getPrivateFieldValue(columns[2], field))
                    .isNotSameAs(getPrivateFieldValue(columns[3], field))
                    .isNotSameAs(getPrivateFieldValue(columns[4], field));
        }
    }

    private static class BatchResult {

        private final List<Integer> values;
        private final int capacity;

        private BatchResult(List<Integer> values, int capacity) {
            this.values = values;
            this.capacity = capacity;
        }
    }

    @ParameterizedTest
    @MethodSource("parameters")
    void testTypesReadWithSplits(int rowGroupSize) throws IOException {
        int number = 10000;
        List<Integer> values = new ArrayList<>(number);
        Random random = new Random();
        for (int i = 0; i < number; i++) {
            int v = random.nextInt(number / 2);
            values.add(v % 10 == 0 ? null : v);
        }

        innerTestTypes(folder, values, rowGroupSize);
    }

    @ParameterizedTest
    @MethodSource("parameters")
    void testDictionary(int rowGroupSize) throws IOException {
        int number = 10000;
        List<Integer> values = new ArrayList<>(number);
        Random random = new Random();
        int[] intValues = new int[10];
        // test large values in dictionary
        for (int i = 0; i < intValues.length; i++) {
            intValues[i] = random.nextInt();
        }
        for (int i = 0; i < number; i++) {
            int v = intValues[random.nextInt(10)];
            values.add(v == 0 ? null : v);
        }

        innerTestTypes(folder, values, rowGroupSize);
    }

    @ParameterizedTest
    @MethodSource("parameters")
    void testPartialDictionary(int rowGroupSize) throws IOException {
        // prepare parquet file
        int number = 10000;
        List<Integer> values = new ArrayList<>(number);
        Random random = new Random();
        int[] intValues = new int[10];
        // test large values in dictionary
        for (int i = 0; i < intValues.length; i++) {
            intValues[i] = random.nextInt();
        }
        for (int i = 0; i < number; i++) {
            int v = i < 5000 ? intValues[random.nextInt(10)] : i;
            values.add(v == 0 ? null : v);
        }

        innerTestTypes(folder, values, rowGroupSize);
    }

    @ParameterizedTest
    @MethodSource("parameters")
    void testContinuousRepetition(int rowGroupSize) throws IOException {
        int number = 10000;
        List<Integer> values = new ArrayList<>(number);
        Random random = new Random();
        for (int i = 0; i < 100; i++) {
            int v = random.nextInt(10);
            for (int j = 0; j < 100; j++) {
                values.add(v == 0 ? null : v);
            }
        }

        innerTestTypes(folder, values, rowGroupSize);
    }

    @ParameterizedTest
    @MethodSource("parameters")
    void testLargeValue(int rowGroupSize) throws IOException {
        int number = 10000;
        List<Integer> values = new ArrayList<>(number);
        Random random = new Random();
        for (int i = 0; i < number; i++) {
            int v = random.nextInt();
            values.add(v % 10 == 0 ? null : v);
        }

        innerTestTypes(folder, values, rowGroupSize);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testReadWithUnprojectedFilter(boolean conjunction) throws IOException {
        RowType rowType =
                RowType.builder()
                        .field("id", DataTypes.INT())
                        .field("status", DataTypes.STRING())
                        .build();
        Path path =
                createTempParquetFileByPaimon(
                        folder,
                        Arrays.asList(
                                GenericRow.of(0, BinaryString.fromString("A")),
                                GenericRow.of(1, BinaryString.fromString("B"))),
                        1024,
                        rowType);
        PredicateBuilder builder = new PredicateBuilder(rowType);
        Predicate status = builder.equal(1, BinaryString.fromString("A"));
        Predicate id = builder.equal(0, -1);
        Predicate predicate =
                conjunction ? PredicateBuilder.and(status, id) : PredicateBuilder.or(status, id);

        // Exercise page pruning without row-group filters masking its behavior.
        Options options = new Options();
        options.setString("parquet.filter.stats.enabled", "false");
        options.setString("parquet.filter.dictionary.enabled", "false");
        options.setString("parquet.filter.bloom.enabled", "false");
        ParquetReaderFactory factory =
                new ParquetReaderFactory(
                        options,
                        rowType.project(new int[] {0}),
                        1024,
                        Collections.singletonList(predicate));
        LocalFileIO io = LocalFileIO.create();
        List<Integer> ids = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                factory.createReader(
                        new FormatReaderContext(io, path, io.getFileSize(path), null, null))) {
            reader.forEachRemaining(row -> ids.add(row.getInt(0)));
        }
        if (conjunction) {
            // AND must retain the projected id predicate, which excludes every row.
            assertThat(ids).isEmpty();
        } else {
            // OR must retain the status match, even though its column is not projected.
            assertThat(ids).contains(0);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testReadWithUnprojectedNestedFilter(boolean conjunction) throws IOException {
        RowType nestedType =
                DataTypes.ROW(
                        DataTypes.FIELD(2, "a", DataTypes.INT()),
                        DataTypes.FIELD(3, "b", DataTypes.INT()));
        RowType rowType =
                RowType.builder().field("id", DataTypes.INT()).field("s", nestedType).build();
        Path path =
                createTempParquetFileByPaimon(
                        folder,
                        Arrays.asList(
                                GenericRow.of(0, GenericRow.of(10, 7)),
                                GenericRow.of(1, GenericRow.of(20, 8))),
                        1024,
                        rowType);
        // Read only s.a, so a filter on s.b references a pruned nested field.
        RowType readType =
                new RowType(
                        Arrays.asList(
                                rowType.getField("id"),
                                rowType.getField("s")
                                        .newType(
                                                new RowType(
                                                        Collections.singletonList(
                                                                nestedType.getField("a"))))));
        PredicateBuilder builder = new PredicateBuilder(rowType);
        FieldRef s = new FieldRef(1, "s", nestedType);
        NestedFieldTransform a = new NestedFieldTransform(s, Collections.singletonList("a"));
        NestedFieldTransform b = new NestedFieldTransform(s, Collections.singletonList("b"));
        Predicate pruned = builder.equal(b, 7);

        if (conjunction) {
            // AND must drop the pruned s.b conjunct but keep pushing the projected s.a one.
            Predicate matching = PredicateBuilder.and(pruned, builder.equal(a, 10));
            Predicate excluding = PredicateBuilder.and(pruned, builder.equal(a, -1));
            assertThat(readIds(path, readType, matching)).contains(0);
            assertThat(readIds(path, readType, excluding)).isEmpty();
        } else {
            // OR touching the pruned s.b must be dropped as a whole.
            Predicate predicate = PredicateBuilder.or(pruned, builder.equal(0, -1));
            assertThat(readIds(path, readType, predicate)).contains(0);
        }
    }

    private List<Integer> readIds(Path path, RowType readType, Predicate predicate)
            throws IOException {
        ParquetReaderFactory factory =
                new ParquetReaderFactory(
                        new Options(), readType, 1024, Collections.singletonList(predicate));
        LocalFileIO io = LocalFileIO.create();
        List<Integer> ids = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                factory.createReader(
                        new FormatReaderContext(io, path, io.getFileSize(path), null, null))) {
            reader.forEachRemaining(row -> ids.add(row.getInt(0)));
        }
        return ids;
    }

    @ParameterizedTest
    @MethodSource("parameters")
    void testProjection(int rowGroupSize) throws IOException {
        int number = 1000;
        List<InternalRow> records = new ArrayList<>(number);
        for (int i = 0; i < number; i++) {
            Integer v = i;
            records.add(newRow(v));
        }

        Path testPath = createTempParquetFileByPaimon(folder, records, rowGroupSize, ROW_TYPE);
        // test reader
        DataType[] fieldTypes = new DataType[] {new DoubleType(), new TinyIntType(), new IntType()};
        ParquetReaderFactory format =
                new ParquetReaderFactory(
                        new Options(),
                        RowType.builder()
                                .fields(fieldTypes, new String[] {"f7", "f2", "f4"})
                                .build(),
                        500,
                        null);

        AtomicInteger cnt = new AtomicInteger(0);
        RecordReader<InternalRow> reader =
                format.createReader(
                        new FormatReaderContext(
                                new LocalFileIO(),
                                testPath,
                                new LocalFileIO().getFileSize(testPath),
                                null,
                                null));
        reader.forEachRemaining(
                row -> {
                    int i = cnt.get();
                    assertThat(row.getDouble(0)).isEqualTo(i);
                    assertThat(row.getByte(1)).isEqualTo((byte) i);
                    assertThat(row.getInt(2)).isEqualTo(i);
                    cnt.incrementAndGet();
                });
    }

    @ParameterizedTest
    @MethodSource("parameters")
    void testProjectionReadUnknownField(int rowGroupSize) throws IOException {
        int number = 1000;
        List<InternalRow> records = new ArrayList<>(number);
        for (int i = 0; i < number; i++) {
            Integer v = i;
            records.add(newRow(v));
        }

        Path testPath = createTempParquetFileByPaimon(folder, records, rowGroupSize, ROW_TYPE);

        // test reader
        DataType[] fieldTypes =
                new DataType[] {
                    new DoubleType(), new TinyIntType(), new IntType(), new VarCharType()
                };
        ParquetReaderFactory format =
                new ParquetReaderFactory(
                        new Options(),
                        // f99 not exist in parquet file.
                        RowType.builder()
                                .fields(fieldTypes, new String[] {"f7", "f2", "f4", "f99"})
                                .build(),
                        500,
                        null);

        AtomicInteger cnt = new AtomicInteger(0);
        RecordReader<InternalRow> reader =
                format.createReader(
                        new FormatReaderContext(
                                new LocalFileIO(),
                                testPath,
                                new LocalFileIO().getFileSize(testPath),
                                null,
                                null));
        reader.forEachRemaining(
                row -> {
                    int i = cnt.get();
                    assertThat(row.getDouble(0)).isEqualTo(i);
                    assertThat(row.getByte(1)).isEqualTo((byte) i);
                    assertThat(row.getInt(2)).isEqualTo(i);
                    assertThat(row.isNullAt(3)).isTrue();
                    cnt.incrementAndGet();
                });
    }

    @RepeatedTest(10)
    void testReadRowPosition() throws IOException {
        int recordNumber = new Random().nextInt(10000) + 1;
        int batchSize = new Random().nextInt(1000) + 1;
        int rowGroupSize = new Random().nextInt(1000) + 1;
        List<InternalRow> records = new ArrayList<>(recordNumber);
        for (int i = 0; i < recordNumber; i++) {
            Integer v = i;
            records.add(newRow(v));
        }

        Path testPath = createTempParquetFileByPaimon(folder, records, rowGroupSize, ROW_TYPE);

        DataType[] fieldTypes = new DataType[] {new DoubleType()};
        ParquetReaderFactory format =
                new ParquetReaderFactory(
                        new Options(),
                        RowType.builder().fields(fieldTypes, new String[] {"f7"}).build(),
                        batchSize,
                        null);

        AtomicInteger cnt = new AtomicInteger(0);
        try (RecordReader<InternalRow> reader =
                format.createReader(
                        new FormatReaderContext(
                                new LocalFileIO(),
                                testPath,
                                new LocalFileIO().getFileSize(testPath),
                                null,
                                null))) {
            reader.forEachRemainingWithPosition(
                    (rowPosition, row) -> {
                        assertThat(row.getDouble(0)).isEqualTo(cnt.get());
                        // check row position
                        assertThat(rowPosition).isEqualTo(cnt.get());
                        cnt.incrementAndGet();
                    });
        }
    }

    @RepeatedTest(10)
    void testReadRowPositionWithRandomFilter() throws IOException {
        int recordNumber = new Random().nextInt(10000) + 1;
        int batchSize = new Random().nextInt(1000) + 1;
        // make row group size = 1, then the row count in one row group will be
        // `parquet.page.size.row.check.min`, which default value is 100
        int rowGroupSize = 1;
        int rowGroupCount = 100;
        int randomStart = new Random().nextInt(10000) + 1;
        List<InternalRow> records = new ArrayList<>(recordNumber);
        for (int i = 0; i < recordNumber; i++) {
            Integer v = i;
            records.add(newRow(v));
        }

        Path testPath = createTempParquetFileByPaimon(folder, records, rowGroupSize, ROW_TYPE);

        DataType[] fieldTypes = new DataType[] {new IntType()};
        // Build filter: f4 > randomStart
        PredicateBuilder builder =
                new PredicateBuilder(
                        new RowType(
                                Collections.singletonList(new DataField(0, "f4", new IntType()))));
        ParquetReaderFactory format =
                new ParquetReaderFactory(
                        new Options(),
                        RowType.builder().fields(fieldTypes, new String[] {"f4"}).build(),
                        batchSize,
                        PredicateBuilder.splitAnd(builder.greaterThan(0, randomStart)));

        AtomicBoolean isFirst = new AtomicBoolean(true);
        try (RecordReader<InternalRow> reader =
                format.createReader(
                        new FormatReaderContext(
                                new LocalFileIO(),
                                testPath,
                                new LocalFileIO().getFileSize(testPath),
                                null,
                                null))) {
            reader.forEachRemainingWithPosition(
                    (rowPosition, row) -> {
                        // check filter
                        // Note: the minimum unit of filter is row group
                        if (isFirst.get()) {
                            assertThat(randomStart - row.getInt(0)).isLessThan(rowGroupCount);
                            isFirst.set(false);
                        }
                        // check row position
                        // Note: in the written file, field f4's value is equaled to row position,
                        // so we can use it to check row position
                        assertThat(rowPosition).isEqualTo(row.getInt(0));
                    });
        }
    }

    @ParameterizedTest
    @CsvSource({"10, paimon", "1000, paimon", "10, origin", "1000, origin"})
    public void testNestedRead(int rowGroupSize, String writerType) throws Exception {
        List<InternalRow> rows = prepareNestedData(1283);
        Path path;
        if ("paimon".equals(writerType)) {
            path = createTempParquetFileByPaimon(folder, rows, rowGroupSize, NESTED_ARRAY_MAP_TYPE);
        } else if ("origin".equals(writerType)) {
            path = createNestedDataByOriginWriter(1283, folder, rowGroupSize);
        } else {
            throw new RuntimeException("Unknown writer type.");
        }
        ParquetReaderFactory format =
                new ParquetReaderFactory(new Options(), NESTED_ARRAY_MAP_TYPE, 500, null);
        RecordReader<InternalRow> reader =
                format.createReader(
                        new FormatReaderContext(
                                new LocalFileIO(),
                                path,
                                new LocalFileIO().getFileSize(path),
                                null,
                                null));
        List<InternalRow> results = new ArrayList<>(1283);
        InternalRowSerializer internalRowSerializer =
                new InternalRowSerializer(NESTED_ARRAY_MAP_TYPE);
        reader.forEachRemaining(row -> results.add(internalRowSerializer.copy(row)));
        compareNestedRow(rows, results);
    }

    @Test
    public void testDecimalWithFixedLengthRead() throws Exception {
        int number = new Random().nextInt(1000) + 100;
        Path path = createDecimalFile(number, folder, 10);

        PredicateBuilder builder = new PredicateBuilder(DECIMAL_TYPE);
        Decimal filterValue = Decimal.fromBigDecimal(new BigDecimal("1234567.67"), 9, 2);
        ParquetReaderFactory format =
                new ParquetReaderFactory(
                        new Options(),
                        DECIMAL_TYPE,
                        500,
                        Collections.singletonList(builder.equal(2, filterValue)));
        RecordReader<InternalRow> reader =
                format.createReader(
                        new FormatReaderContext(
                                new LocalFileIO(),
                                path,
                                new LocalFileIO().getFileSize(path),
                                null,
                                null));
        List<InternalRow> results = new ArrayList<>(number);
        InternalRowSerializer internalRowSerializer = new InternalRowSerializer(DECIMAL_TYPE);
        reader.forEachRemaining(row -> results.add(internalRowSerializer.copy(row)));
        assertThat(results).hasSize(number);

        BigDecimal decimalValue0 = new BigDecimal("123.67");
        BigDecimal decimalValue1 = new BigDecimal("12345.67");
        BigDecimal decimalValue2 = new BigDecimal("1234567.67");
        BigDecimal decimalValue3 = new BigDecimal("123456789123.67");
        BigDecimal decimalValue4 = new BigDecimal("123456789123456789123456789123.67");

        for (InternalRow internalRow : results) {
            assertThat(internalRow.getDecimal(0, 3, 2).toBigDecimal()).isEqualTo(decimalValue0);
            assertThat(internalRow.getDecimal(1, 6, 2).toBigDecimal()).isEqualTo(decimalValue1);
            assertThat(internalRow.getDecimal(2, 9, 2).toBigDecimal()).isEqualTo(decimalValue2);
            assertThat(internalRow.getDecimal(3, 12, 2).toBigDecimal()).isEqualTo(decimalValue3);
            assertThat(internalRow.getDecimal(4, 32, 2).toBigDecimal()).isEqualTo(decimalValue4);
        }
    }

    @Test
    public void testNestedNullMapKey() {
        List<InternalRow> rows = prepareNestedData(1283, true);
        assertThatThrownBy(
                        () ->
                                createTempParquetFileByPaimon(
                                        folder, rows, 10, NESTED_ARRAY_MAP_TYPE),
                        "Parquet does not support null keys in a map. "
                                + "See https://github.com/apache/parquet-format/blob/master/LogicalTypes.md#maps for more details.")
                .isInstanceOf(RuntimeException.class);
    }

    @Test
    public void testConvertToParquetTypeWithId() {
        List<DataField> nestedFields =
                Arrays.asList(
                        new DataField(3, "v1", DataTypes.INT()),
                        new DataField(4, "v2", DataTypes.STRING()));
        List<DataField> fields =
                Arrays.asList(
                        new DataField(0, "a", DataTypes.INT()),
                        new DataField(1, "b", DataTypes.ARRAY(DataTypes.STRING())),
                        new DataField(
                                2,
                                "c",
                                DataTypes.MAP(
                                        DataTypes.INT(),
                                        DataTypes.MAP(
                                                DataTypes.BIGINT(), new RowType(nestedFields)))));
        RowType rowType = new RowType(fields);

        int baseId = 536870911;
        int depthLimit = 1 << 10;
        Type innerMapValueType =
                new GroupType(
                                Type.Repetition.OPTIONAL,
                                "value",
                                Types.primitive(INT32, Type.Repetition.OPTIONAL)
                                        .named("v1")
                                        .withId(3),
                                Types.primitive(
                                                PrimitiveType.PrimitiveTypeName.BINARY,
                                                Type.Repetition.OPTIONAL)
                                        .as(LogicalTypeAnnotation.stringType())
                                        .named("v2")
                                        .withId(4))
                        .withId(baseId + depthLimit * 2 + 2);
        Type outerMapValueType =
                ConversionPatterns.mapType(
                                Type.Repetition.OPTIONAL,
                                "value",
                                "key_value",
                                Types.primitive(INT64, Type.Repetition.REQUIRED)
                                        .named("key")
                                        .withId(baseId - depthLimit * 2 - 2),
                                innerMapValueType)
                        .withId(baseId + depthLimit * 2 + 1);
        Type expected =
                new MessageType(
                        ParquetSchemaConverter.PAIMON_SCHEMA,
                        Types.primitive(INT32, Type.Repetition.OPTIONAL).named("a").withId(0),
                        ConversionPatterns.listOfElements(
                                        Type.Repetition.OPTIONAL,
                                        "b",
                                        Types.primitive(
                                                        PrimitiveType.PrimitiveTypeName.BINARY,
                                                        Type.Repetition.OPTIONAL)
                                                .as(LogicalTypeAnnotation.stringType())
                                                .named("element")
                                                .withId(baseId + depthLimit + 1))
                                .withId(1),
                        ConversionPatterns.mapType(
                                        Type.Repetition.OPTIONAL,
                                        "c",
                                        "key_value",
                                        Types.primitive(INT32, Type.Repetition.REQUIRED)
                                                .named("key")
                                                .withId(baseId - depthLimit * 2 - 1),
                                        outerMapValueType)
                                .withId(2));
        Type actual = ParquetSchemaConverter.convertToParquetMessageType(rowType);
        assertThat(actual).isEqualTo(expected);
    }

    @Test
    void testFooterCacheDoesNotDecryptUnprojectedColumns() throws Exception {
        Path path = new Path(folder.getPath(), "encrypted-column.parquet");
        MessageType schema =
                Types.buildMessage()
                        .optional(INT32)
                        .named("id")
                        .optional(INT32)
                        .named("payload")
                        .named("test");
        KeyGenerator keys = KeyGenerator.getInstance("AES");
        keys.init(128);
        ColumnPath payload = ColumnPath.get("payload");
        ColumnEncryptionProperties column =
                ColumnEncryptionProperties.builder(payload)
                        .withKey(keys.generateKey().getEncoded())
                        .build();
        FileEncryptionProperties encryption =
                FileEncryptionProperties.builder(keys.generateKey().getEncoded())
                        .withPlaintextFooter()
                        .withEncryptedColumns(Collections.singletonMap(payload, column))
                        .build();
        try (ParquetWriter<Group> writer =
                ExampleParquetWriter.builder(
                                HadoopOutputFile.fromPath(
                                        new org.apache.hadoop.fs.Path(path.toString()),
                                        new Configuration()))
                        .withType(schema)
                        .withEncryption(encryption)
                        .build()) {
            writer.write(
                    new SimpleGroupFactory(schema)
                            .newGroup()
                            .append("id", 7)
                            .append("payload", 42));
        }

        LocalFileIO io = LocalFileIO.create();
        RowType projection = RowType.builder().field("id", DataTypes.INT()).build();
        ParquetReaderFactory factory =
                new ParquetReaderFactory(new Options(), projection, 1024, null);
        FileReadCache cache = new FileReadCache(8 << 20);
        FormatReaderContext context =
                new FormatReaderContext(io, path, io.getFileSize(path), null, null, cache);
        try (RecordReader<InternalRow> reader = factory.createReader(context)) {
            assertThat(reader.readBatch().next().getInt(0)).isEqualTo(7);
        }
        assertThat(cache.retainedBytes()).isZero();
    }

    @Test
    public void testReadBinaryWrittenByParquet() throws Exception {
        Path path = new Path(folder.getPath(), UUID.randomUUID().toString());
        Configuration conf = new Configuration();
        MessageType schema =
                new MessageType(
                        "origin-parquet",
                        Types.primitive(
                                        PrimitiveType.PrimitiveTypeName.BINARY,
                                        Type.Repetition.REQUIRED)
                                .named("f0")
                                .withId(0),
                        Types.primitive(
                                        PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY,
                                        Type.Repetition.REQUIRED)
                                .length(10)
                                .named("f1")
                                .withId(1));

        List<InternalRow> targetRows = new ArrayList<>();
        try (ParquetWriter<Group> writer =
                ExampleParquetWriter.builder(
                                HadoopOutputFile.fromPath(
                                        new org.apache.hadoop.fs.Path(path.toString()), conf))
                        .withWriteMode(ParquetFileWriter.Mode.OVERWRITE)
                        .withConf(new Configuration())
                        .withType(schema)
                        .build()) {
            SimpleGroupFactory simpleGroupFactory = new SimpleGroupFactory(schema);
            for (int i = 0; i < 100; i++) {
                Group row = simpleGroupFactory.newGroup();
                byte[] randomLengthBytes = new byte[ThreadLocalRandom.current().nextInt(1, 100)];
                byte[] fixedLengthBytes = new byte[10];
                ThreadLocalRandom.current().nextBytes(randomLengthBytes);
                ThreadLocalRandom.current().nextBytes(fixedLengthBytes);

                targetRows.add(GenericRow.of(randomLengthBytes, fixedLengthBytes));

                row.append("f0", Binary.fromConstantByteArray(randomLengthBytes));
                row.append("f1", Binary.fromConstantByteArray(fixedLengthBytes));
                writer.write(row);
            }
        } catch (IOException e) {
            throw new RuntimeException("Create data by parquet origin writer failed.");
        }

        RowType paimonRowType =
                RowType.builder()
                        .fields(new VarBinaryType(VarCharType.MAX_LENGTH), new BinaryType(10))
                        .build();

        ParquetReaderFactory format =
                new ParquetReaderFactory(new Options(), paimonRowType, 500, null);

        RecordReader<InternalRow> reader =
                format.createReader(
                        new FormatReaderContext(
                                new LocalFileIO(),
                                path,
                                new LocalFileIO().getFileSize(path),
                                null,
                                null));
        reader.forEachRemaining(
                row -> {
                    Assertions.assertArrayEquals(row.getBinary(0), row.getBinary(0));
                    Assertions.assertArrayEquals(row.getBinary(1), row.getBinary(1));
                });
    }

    @Test
    public void testReadByteStreamSplitWrittenByParquet() throws Exception {
        Path path = new Path(folder.getPath(), UUID.randomUUID().toString());
        Configuration conf = new Configuration();
        MessageType schema =
                new MessageType(
                        "origin-parquet",
                        Types.required(PrimitiveType.PrimitiveTypeName.FLOAT).named("f0").withId(0),
                        Types.required(PrimitiveType.PrimitiveTypeName.DOUBLE)
                                .named("f1")
                                .withId(1),
                        Types.optional(PrimitiveType.PrimitiveTypeName.FLOAT).named("f2").withId(2),
                        Types.optional(PrimitiveType.PrimitiveTypeName.DOUBLE)
                                .named("f3")
                                .withId(3));

        int size = 8193;
        try (ParquetWriter<Group> writer =
                ExampleParquetWriter.builder(
                                HadoopOutputFile.fromPath(
                                        new org.apache.hadoop.fs.Path(path.toString()), conf))
                        .withWriteMode(ParquetFileWriter.Mode.OVERWRITE)
                        .withConf(conf)
                        .withType(schema)
                        .withDictionaryEncoding(false)
                        .withByteStreamSplitEncoding(true)
                        .build()) {
            SimpleGroupFactory groups = new SimpleGroupFactory(schema);
            for (int i = 1; i <= size; i++) {
                Group row = groups.newGroup().append("f0", i * 0.1f).append("f1", i * 0.01d);
                if (i % 3 != 0) {
                    row.append("f2", i * 0.5f);
                }
                if (i % 5 != 0) {
                    row.append("f3", i * 0.25d);
                }
                writer.write(row);
            }
        }

        RowType rowType =
                RowType.of(new FloatType(), new DoubleType(), new FloatType(), new DoubleType());
        ParquetReaderFactory format = new ParquetReaderFactory(new Options(), rowType, 500, null);
        AtomicInteger count = new AtomicInteger();
        try (RecordReader<InternalRow> reader =
                format.createReader(
                        new FormatReaderContext(
                                new LocalFileIO(),
                                path,
                                new LocalFileIO().getFileSize(path),
                                null,
                                null))) {
            reader.forEachRemaining(
                    row -> {
                        int i = count.incrementAndGet();
                        assertThat(row.getFloat(0)).isEqualTo(i * 0.1f);
                        assertThat(row.getDouble(1)).isEqualTo(i * 0.01d);
                        if (i % 3 == 0) {
                            assertThat(row.isNullAt(2)).isTrue();
                        } else {
                            assertThat(row.getFloat(2)).isEqualTo(i * 0.5f);
                        }
                        if (i % 5 == 0) {
                            assertThat(row.isNullAt(3)).isTrue();
                        } else {
                            assertThat(row.getDouble(3)).isEqualTo(i * 0.25d);
                        }
                    });
        }
        assertThat(count.get()).isEqualTo(size);
    }

    @Test
    public void testReadTimestampNanosWrittenByParquet() throws Exception {
        Path path = new Path(folder.getPath(), UUID.randomUUID().toString());
        Configuration conf = new Configuration();
        Type timestampNanosType =
                Types.primitive(INT64, Type.Repetition.REQUIRED)
                        .as(
                                LogicalTypeAnnotation.timestampType(
                                        false, LogicalTypeAnnotation.TimeUnit.NANOS))
                        .named("f0")
                        .withId(0);
        Type arrayTimestampNanosType =
                ConversionPatterns.listOfElements(
                                Type.Repetition.OPTIONAL,
                                "f1",
                                Types.primitive(INT64, Type.Repetition.OPTIONAL)
                                        .as(
                                                LogicalTypeAnnotation.timestampType(
                                                        false,
                                                        LogicalTypeAnnotation.TimeUnit.NANOS))
                                        .named("element")
                                        .withId(2))
                        .withId(1);
        MessageType schema =
                new MessageType("origin-parquet", timestampNanosType, arrayTimestampNanosType);
        long[] nanosValues = new long[] {1704067200123456789L, -123456789L};

        try (ParquetWriter<Group> writer =
                ExampleParquetWriter.builder(
                                HadoopOutputFile.fromPath(
                                        new org.apache.hadoop.fs.Path(path.toString()), conf))
                        .withWriteMode(ParquetFileWriter.Mode.OVERWRITE)
                        .withConf(new Configuration())
                        .withType(schema)
                        .build()) {
            SimpleGroupFactory simpleGroupFactory = new SimpleGroupFactory(schema);
            for (long nanos : nanosValues) {
                Group row = simpleGroupFactory.newGroup();
                row.append("f0", nanos);
                Group array = row.addGroup("f1");
                array.addGroup(0).add(0, nanos);
                array.addGroup(0).add(0, nanos + 1);
                writer.write(row);
            }
        }

        RowType paimonRowType =
                RowType.builder()
                        .fields(new TimestampType(9), new ArrayType(new TimestampType(9)))
                        .build();
        ParquetReaderFactory format =
                new ParquetReaderFactory(new Options(), paimonRowType, 500, null);
        AtomicInteger count = new AtomicInteger(0);
        try (RecordReader<InternalRow> reader =
                format.createReader(
                        new FormatReaderContext(
                                new LocalFileIO(),
                                path,
                                new LocalFileIO().getFileSize(path),
                                null,
                                null))) {
            reader.forEachRemaining(
                    row -> {
                        long nanos = nanosValues[count.get()];
                        assertThat(row.getTimestamp(0, 9)).isEqualTo(timestampFromNanos(nanos));
                        assertThat(row.getArray(1).getTimestamp(0, 9))
                                .isEqualTo(timestampFromNanos(nanos));
                        assertThat(row.getArray(1).getTimestamp(1, 9))
                                .isEqualTo(timestampFromNanos(nanos + 1));
                        count.incrementAndGet();
                    });
        }
        assertThat(count.get()).isEqualTo(nanosValues.length);
    }

    @Test
    public void testReadWriteVector() throws Exception {
        RowType rowType =
                RowType.builder()
                        .fields(DataTypes.INT(), DataTypes.VECTOR(3, DataTypes.FLOAT()))
                        .build();
        List<InternalRow> rows =
                Arrays.asList(
                        GenericRow.of(1, BinaryVector.fromPrimitiveArray(new float[] {1, 2, 3})),
                        GenericRow.of(2, BinaryVector.fromPrimitiveArray(new float[] {4, 5, 6})));

        Path path = createTempParquetFileByPaimon(folder, rows, 1024, rowType);
        ParquetReaderFactory format = new ParquetReaderFactory(new Options(), rowType, 500, null);

        RecordReader<InternalRow> reader =
                format.createReader(
                        new FormatReaderContext(
                                new LocalFileIO(),
                                path,
                                new LocalFileIO().getFileSize(path),
                                null,
                                null));
        List<InternalRow> results = new ArrayList<>();
        InternalRowSerializer serializer = new InternalRowSerializer(rowType);
        reader.forEachRemaining(row -> results.add(serializer.copy(row)));

        assertThat(results).hasSize(2);
        assertThat(results.get(0).getInt(0)).isEqualTo(1);
        assertVector(results.get(0).getVector(1), new float[] {1, 2, 3});
        assertThat(results.get(1).getInt(0)).isEqualTo(2);
        assertVector(results.get(1).getVector(1), new float[] {4, 5, 6});
    }

    @Test
    public void testWriteVectorLengthMismatch() {
        RowType rowType =
                RowType.builder()
                        .fields(DataTypes.INT(), DataTypes.VECTOR(3, DataTypes.FLOAT()))
                        .build();
        List<InternalRow> rows =
                Collections.singletonList(
                        GenericRow.of(
                                1, BinaryVector.fromPrimitiveArray(new float[] {1, 2, 3, 4})));

        assertThatThrownBy(() -> createTempParquetFileByPaimon(folder, rows, 1024, rowType))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Vector length mismatch: expected 3 but got 4");
    }

    private void innerTestTypes(File folder, List<Integer> records, int rowGroupSize)
            throws IOException {
        List<InternalRow> rows = records.stream().map(this::newRow).collect(Collectors.toList());
        Path testPath = createTempParquetFileByPaimon(folder, rows, rowGroupSize, ROW_TYPE);
        int len = testReadingFile(subList(records, 0), testPath);
        assertThat(len).isEqualTo(records.size());
    }

    private static void assertVector(InternalVector vector, float[] expected) {
        Assertions.assertArrayEquals(expected, vector.toFloatArray());
    }

    private Path createTempParquetFileByPaimon(
            File folder, List<InternalRow> rows, int rowGroupSize, RowType rowType)
            throws IOException {
        // write data
        Path path = new Path(folder.getPath(), UUID.randomUUID().toString());
        Options conf = new Options();
        conf.setInteger("parquet.block.size", rowGroupSize);
        if (ThreadLocalRandom.current().nextBoolean()) {
            conf.set("parquet.enable.dictionary", "false");
        }
        ParquetWriterFactory factory =
                new ParquetWriterFactory(new RowDataParquetBuilder(rowType, conf));
        String[] candidates = new String[] {"snappy", "zstd", "gzip"};
        String compress = candidates[new Random().nextInt(3)];
        FormatWriter writer =
                factory.create(new LocalFileIO().newOutputStream(path, false), compress);
        for (InternalRow row : rows) {
            writer.addElement(row);
        }

        writer.close();
        return path;
    }

    private int testReadingFile(List<Integer> expected, Path path) throws IOException {
        ParquetReaderFactory format = new ParquetReaderFactory(new Options(), ROW_TYPE, 500, null);

        RecordReader<InternalRow> reader =
                format.createReader(
                        new FormatReaderContext(
                                new LocalFileIO(),
                                path,
                                new LocalFileIO().getFileSize(path),
                                null,
                                null));

        AtomicInteger cnt = new AtomicInteger(0);
        final AtomicReference<InternalRow> previousRow = new AtomicReference<>();
        reader.forEachRemaining(
                row -> {
                    if (previousRow.get() == null) {
                        previousRow.set(row);
                    } else {
                        // ParquetColumnarRowInputFormat should only have one row instance.
                        assertThat(row).isSameAs(previousRow.get());
                    }
                    Integer v = expected.get(cnt.get());
                    if (v == null) {
                        for (int i = 0; i < 35; i++) {
                            assertThat(row.isNullAt(i)).isTrue();
                        }
                    } else {
                        assertThat(row.getString(0)).hasToString("" + v);
                        assertThat(row.getBoolean(1)).isEqualTo(v % 2 == 0);
                        assertThat(row.getByte(2)).isEqualTo(v.byteValue());
                        assertThat(row.getShort(3)).isEqualTo(v.shortValue());
                        assertThat(row.getInt(4)).isEqualTo(v.intValue());
                        assertThat(row.getLong(5)).isEqualTo(v.longValue());
                        assertThat(row.getFloat(6)).isEqualTo(v.floatValue());
                        assertThat(row.getDouble(7)).isEqualTo(v.doubleValue());
                        assertThat(row.getTimestamp(8, 3)).isEqualTo(toMills(v));
                        assertThat(row.getTimestamp(9, 6)).isEqualTo(toMicros(v));
                        assertThat(row.getTimestamp(10, 9)).isEqualTo(toNanos(v));
                        if (Decimal.fromBigDecimal(BigDecimal.valueOf(v), 5, 0) == null) {
                            assertThat(row.isNullAt(11)).isTrue();
                            assertThat(row.isNullAt(14)).isTrue();
                            assertThat(row.isNullAt(26)).isTrue();
                            assertThat(row.isNullAt(29)).isTrue();
                        } else {
                            assertThat(row.getDecimal(11, 5, 0))
                                    .isEqualTo(Decimal.fromBigDecimal(BigDecimal.valueOf(v), 5, 0));
                            assertThat(row.getDecimal(14, 5, 0))
                                    .isEqualTo(Decimal.fromBigDecimal(BigDecimal.valueOf(v), 5, 0));
                            assertThat(row.getArray(26).getDecimal(0, 5, 0))
                                    .isEqualTo(Decimal.fromBigDecimal(BigDecimal.valueOf(v), 5, 0));
                            assertThat(row.getArray(29).getDecimal(0, 5, 0))
                                    .isEqualTo(Decimal.fromBigDecimal(BigDecimal.valueOf(v), 5, 0));
                        }
                        assertThat(row.getDecimal(12, 15, 2))
                                .isEqualTo(Decimal.fromUnscaledLong(v.longValue(), 15, 2));
                        assertThat(row.getDecimal(13, 20, 0).toBigDecimal())
                                .isEqualTo(BigDecimal.valueOf(v));
                        assertThat(row.getDecimal(15, 15, 0).toBigDecimal())
                                .isEqualTo(BigDecimal.valueOf(v));
                        assertThat(row.getDecimal(16, 20, 0).toBigDecimal())
                                .isEqualTo(BigDecimal.valueOf(v));
                        assertThat(row.getArray(17).getString(0)).hasToString("" + v);
                        assertThat(row.getArray(18).getBoolean(0)).isEqualTo(v % 2 == 0);
                        assertThat(row.getArray(19).getByte(0)).isEqualTo(v.byteValue());
                        assertThat(row.getArray(20).getShort(0)).isEqualTo(v.shortValue());
                        assertThat(row.getArray(21).getInt(0)).isEqualTo(v.intValue());
                        assertThat(row.getArray(22).getLong(0)).isEqualTo(v.longValue());
                        assertThat(row.getArray(23).getFloat(0)).isEqualTo(v.floatValue());
                        assertThat(row.getArray(24).getDouble(0)).isEqualTo(v.doubleValue());
                        assertThat(row.getArray(25).getTimestamp(0, 9).toLocalDateTime())
                                .isEqualTo(toDateTime(v));

                        assertThat(row.getArray(27).getDecimal(0, 15, 0))
                                .isEqualTo(Decimal.fromBigDecimal(BigDecimal.valueOf(v), 15, 0));
                        assertThat(row.getArray(28).getDecimal(0, 20, 0))
                                .isEqualTo(Decimal.fromBigDecimal(BigDecimal.valueOf(v), 20, 0));
                        assertThat(row.getArray(30).getDecimal(0, 15, 0))
                                .isEqualTo(Decimal.fromBigDecimal(BigDecimal.valueOf(v), 15, 0));
                        assertThat(row.getArray(31).getDecimal(0, 20, 0))
                                .isEqualTo(Decimal.fromBigDecimal(BigDecimal.valueOf(v), 20, 0));
                        assertThat(row.getMap(32).valueArray().getString(0)).hasToString("" + v);
                        assertThat(row.getMap(33).valueArray().getBoolean(0)).isEqualTo(v % 2 == 0);
                        assertThat(row.getMap(34).keyArray().getString(0)).hasToString("" + v);
                        assertThat(row.getRow(35, 2).getString(0)).hasToString("" + v);
                        assertThat(row.getRow(35, 2).getInt(1)).isEqualTo(v.intValue());
                    }
                    cnt.incrementAndGet();
                });

        return cnt.get();
    }

    private InternalRow newRow(Integer v) {
        if (v == null) {
            return new GenericRow(ROW_TYPE.getFieldCount());
        }

        BinaryString str = BinaryString.fromString("" + v);

        Map<BinaryString, BinaryString> f30 = new HashMap<>();
        f30.put(str, str);

        Map<Integer, Boolean> f31 = new HashMap<>();
        f31.put(v, v % 2 == 0);

        Map<BinaryString, Integer> f32 = new HashMap<>();
        f32.put(str, v);

        Map<Timestamp, BinaryString> f34 = new HashMap<>();
        f34.put(toMicros(v), str);

        return GenericRow.of(
                str,
                v % 2 == 0,
                v.byteValue(),
                v.shortValue(),
                v,
                v.longValue(),
                v.floatValue(),
                v.doubleValue(),
                toMills(v),
                toMicros(v),
                toNanos(v),
                Decimal.fromBigDecimal(BigDecimal.valueOf(v), 5, 0),
                Decimal.fromUnscaledLong(v.longValue(), 15, 2),
                Decimal.fromBigDecimal(BigDecimal.valueOf(v), 20, 0),
                Decimal.fromBigDecimal(BigDecimal.valueOf(v), 5, 0),
                Decimal.fromBigDecimal(BigDecimal.valueOf(v), 15, 0),
                Decimal.fromBigDecimal(BigDecimal.valueOf(v), 20, 0),
                new GenericArray(new Object[] {str, null}),
                new GenericArray(new Object[] {v % 2 == 0, null}),
                new GenericArray(new Object[] {v.byteValue(), null}),
                new GenericArray(new Object[] {v.shortValue(), null}),
                new GenericArray(new Object[] {v, null}),
                new GenericArray(new Object[] {v.longValue(), null}),
                new GenericArray(new Object[] {v.floatValue(), null}),
                new GenericArray(new Object[] {v.doubleValue(), null}),
                new GenericArray(new Object[] {toNanos(v), null}),
                Decimal.fromBigDecimal(BigDecimal.valueOf(v), 5, 0) == null
                        ? null
                        : new GenericArray(
                                new Object[] {
                                    Decimal.fromBigDecimal(BigDecimal.valueOf(v), 5, 0), null
                                }),
                new GenericArray(
                        new Object[] {Decimal.fromBigDecimal(BigDecimal.valueOf(v), 15, 0), null}),
                new GenericArray(
                        new Object[] {Decimal.fromBigDecimal(BigDecimal.valueOf(v), 20, 0), null}),
                Decimal.fromBigDecimal(BigDecimal.valueOf(v), 5, 0) == null
                        ? null
                        : new GenericArray(
                                new Object[] {
                                    Decimal.fromBigDecimal(BigDecimal.valueOf(v), 5, 0), null
                                }),
                new GenericArray(
                        new Object[] {Decimal.fromBigDecimal(BigDecimal.valueOf(v), 15, 0), null}),
                new GenericArray(
                        new Object[] {Decimal.fromBigDecimal(BigDecimal.valueOf(v), 20, 0), null}),
                new GenericMap(f30),
                new GenericMap(f31),
                new GenericMap(f32),
                GenericRow.of(str, v),
                new GenericMap(f34));
    }

    private Timestamp timestampFromNanos(long nanos) {
        return Timestamp.fromEpochMillis(
                Math.floorDiv(nanos, 1_000_000L), (int) Math.floorMod(nanos, 1_000_000L));
    }

    private Timestamp toMills(Integer v) {
        return Timestamp.fromEpochMillis(
                Timestamp.fromLocalDateTime(toDateTime(v)).getMillisecond());
    }

    private Timestamp toMicros(Integer v) {
        return Timestamp.fromMicros(Timestamp.fromLocalDateTime(toDateTime(v)).toMicros());
    }

    private Timestamp toNanos(Integer v) {
        return Timestamp.fromLocalDateTime(toDateTime(v));
    }

    private LocalDateTime toDateTime(Integer v) {
        v = (v > 0 ? v : -v) % 10000;
        return BASE_TIME.plusNanos(v).plusSeconds(v);
    }

    private static <T> List<T> subList(List<T> list, int i) {
        return list.subList(i, list.size());
    }

    private List<InternalRow> prepareNestedData(int rowNum) {
        return prepareNestedData(rowNum, false);
    }

    private List<InternalRow> prepareNestedData(int rowNum, boolean nullMapKey) {
        List<InternalRow> rows = new ArrayList<>(rowNum);

        for (int i = 0; i < rowNum; i++) {
            Integer v = i;
            Map<BinaryString, BinaryString> mp1 = new HashMap<>();
            mp1.put(
                    nullMapKey ? null : BinaryString.fromString("key_" + i),
                    BinaryString.fromString("val_" + i));
            Map<BinaryString, BinaryString> mp2 = new HashMap<>();
            mp2.put(BinaryString.fromString("key_" + i), null);
            mp2.put(BinaryString.fromString("key@" + i), BinaryString.fromString("val@" + i));

            rows.add(
                    GenericRow.of(
                            v,
                            new GenericArray(new Object[] {v, v + 1}),
                            new GenericArray(
                                    new Object[] {
                                        new GenericArray(new Object[] {i, i + 1, null}),
                                        new GenericArray(new Object[] {i, i + 2, null}),
                                        new GenericArray(new Object[] {}),
                                        null
                                    }),
                            new GenericArray(
                                    new GenericMap[] {
                                        null, new GenericMap(mp1), new GenericMap(mp2)
                                    }),
                            new GenericArray(
                                    new GenericRow[] {GenericRow.of(i), GenericRow.of(i + 1)}),
                            GenericRow.of(
                                    i,
                                    new GenericArray(
                                            new GenericRow[] {
                                                GenericRow.of(
                                                        new GenericArray(
                                                                new Object[] {
                                                                    new GenericArray(
                                                                            new Object[] {
                                                                                i, i + 1, null
                                                                            }),
                                                                    new GenericArray(
                                                                            new Object[] {
                                                                                i, i + 2, null
                                                                            }),
                                                                    new GenericArray(
                                                                            new Object[] {}),
                                                                    null
                                                                }),
                                                        i)
                                            })),
                            null));
        }
        return rows;
    }

    private Path createNestedDataByOriginWriter(int rowNum, File tmpDir, int rowGroupSize) {
        Path path = new Path(tmpDir.getPath(), UUID.randomUUID().toString());
        Configuration conf = new Configuration();
        conf.setInt("parquet.block.size", rowGroupSize);
        MessageType schema =
                ParquetSchemaConverter.convertToParquetMessageType(NESTED_ARRAY_MAP_TYPE);
        try (ParquetWriter<Group> writer =
                ExampleParquetWriter.builder(
                                HadoopOutputFile.fromPath(
                                        new org.apache.hadoop.fs.Path(path.toString()), conf))
                        .withWriteMode(ParquetFileWriter.Mode.OVERWRITE)
                        .withConf(new Configuration())
                        .withType(schema)
                        .build()) {
            SimpleGroupFactory simpleGroupFactory = new SimpleGroupFactory(schema);
            for (int i = 0; i < rowNum; i++) {
                Group row = simpleGroupFactory.newGroup();
                // add int
                row.append("f0", i);

                // add array<int>
                Group f1 = row.addGroup("f1");
                createParquetArrayGroup(f1, i, i + 1);

                // add array<array<int>>
                Group f2 = row.addGroup("f2");
                createParquetDoubleNestedArray(f2, i);

                // add array<map>
                Group f3 = row.addGroup("f3");
                f3.addGroup(0);
                Group mapList = f3.addGroup(0);
                Group map1 = mapList.addGroup(0);
                createParquetMapGroup(map1, "key_" + i, "val_" + i);
                Group map2 = mapList.addGroup(0);
                createParquetMapGroup(map2, "key_" + i, null);
                createParquetMapGroup(map2, "key@" + i, "val@" + i);

                // add array<row>
                Group f4 = row.addGroup("f4");
                Group rowList = f4.addGroup(0);
                Group row1 = rowList.addGroup(0);
                row1.add(0, i);
                Group row2 = rowList.addGroup(0);
                row2.add(0, i + 1);
                f4.addGroup(0);

                // add ROW<`f0` INT , `f1` INTARRAY<ROW<`b` ARRAY<ARRAY<INT>>, `c` INT>>>>
                Group f5 = row.addGroup("f5");
                f5.add(0, i);
                Group arrayRow = f5.addGroup(1);
                Group insideRow = arrayRow.addGroup(0).addGroup(0);
                Group insideArray = insideRow.addGroup(0);
                createParquetDoubleNestedArray(insideArray, i);
                insideRow.add(1, i);
                arrayRow.addGroup(0);
                writer.write(row);
            }
        } catch (Exception e) {
            throw new RuntimeException("Create nested data by parquet origin writer failed.");
        }
        return path;
    }

    private Path createDecimalFile(int rowNum, File tmpDir, int rowGroupSize) {
        Path path = new Path(tmpDir.getPath(), UUID.randomUUID().toString());
        Configuration conf = new Configuration();
        conf.setInt("parquet.block.size", rowGroupSize);
        List<Type> types = new ArrayList<>();

        for (DataField dataField : DECIMAL_TYPE.getFields()) {
            String name = dataField.name();
            int fieldId = dataField.id();
            int precision = ((DecimalType) dataField.type()).getPrecision();
            int scale = ((DecimalType) dataField.type()).getScale();
            Type.Repetition repetition =
                    dataField.type().isNullable()
                            ? Type.Repetition.OPTIONAL
                            : Type.Repetition.REQUIRED;

            types.add(
                    Types.primitive(FIXED_LEN_BYTE_ARRAY, repetition)
                            .as(LogicalTypeAnnotation.decimalType(scale, precision))
                            .length(computeMinBytesForDecimalPrecision(precision))
                            .named(name)
                            .withId(fieldId));
        }

        MessageType schema = new MessageType("paimon_schema", types);

        List<Binary> decimalBytesList = new ArrayList<>();

        BigDecimal decimalValue = new BigDecimal("123.67");
        int scale = 2;
        byte[] decimalBytes =
                decimalValue.setScale(scale, RoundingMode.HALF_UP).unscaledValue().toByteArray();
        Binary binaryValue = Binary.fromByteArray(decimalBytes);
        decimalBytesList.add(binaryValue);

        decimalValue = new BigDecimal("12345.67");
        decimalBytes =
                decimalValue.setScale(scale, RoundingMode.HALF_UP).unscaledValue().toByteArray();
        binaryValue = Binary.fromByteArray(decimalBytes);
        decimalBytesList.add(binaryValue);

        decimalValue = new BigDecimal("1234567.67");
        decimalBytes =
                decimalValue.setScale(scale, RoundingMode.HALF_UP).unscaledValue().toByteArray();
        binaryValue = Binary.fromByteArray(decimalBytes);
        decimalBytesList.add(binaryValue);

        decimalValue = new BigDecimal("123456789123.67");
        decimalBytes =
                decimalValue.setScale(scale, RoundingMode.HALF_UP).unscaledValue().toByteArray();
        binaryValue = Binary.fromByteArray(decimalBytes);
        decimalBytesList.add(binaryValue);

        decimalValue = new BigDecimal("123456789123456789123456789123.67");
        decimalBytes =
                decimalValue.setScale(scale, RoundingMode.HALF_UP).unscaledValue().toByteArray();
        binaryValue = Binary.fromByteArray(decimalBytes);
        decimalBytesList.add(binaryValue);

        try (ParquetWriter<Group> writer =
                ExampleParquetWriter.builder(
                                HadoopOutputFile.fromPath(
                                        new org.apache.hadoop.fs.Path(path.toString()), conf))
                        .withWriteMode(ParquetFileWriter.Mode.OVERWRITE)
                        .withConf(new Configuration())
                        .withType(schema)
                        .build()) {
            SimpleGroupFactory simpleGroupFactory = new SimpleGroupFactory(schema);
            for (int i = 0; i < rowNum; i++) {

                Group row = simpleGroupFactory.newGroup();

                for (int j = 0; j < DECIMAL_TYPE.getFields().size(); j++) {
                    row.append("f" + j, decimalBytesList.get(j));
                }

                writer.write(row);
            }
        } catch (Exception e) {
            throw new RuntimeException("Create data by parquet origin writer failed.", e);
        }
        return path;
    }

    private void createParquetDoubleNestedArray(Group group, int i) {
        Group outside = group.addGroup(0);
        Group inside = outside.addGroup(0);
        createParquetArrayGroup(inside, i, i + 1);
        Group inside2 = outside.addGroup(0);
        createParquetArrayGroup(inside2, i, i + 2);
        // create empty array []
        outside.addGroup(0);
        // create null
        group.addGroup(0);
    }

    private void createParquetArrayGroup(Group group, int i, int j) {
        Group element = group.addGroup(0);
        element.add(0, i);
        element = group.addGroup(0);
        element.add(0, j);
        group.addGroup(0);
    }

    private void createParquetMapGroup(Group map, String key, String value) {
        Group entry = map.addGroup(0);
        entry.append("key", key);
        if (value != null) {
            entry.append("value", value);
        }
    }

    private void compareNestedRow(List<InternalRow> rows, List<InternalRow> results) {
        Assertions.assertEquals(rows.size(), results.size());

        for (InternalRow result : results) {
            int index = result.getInt(0);
            InternalRow origin = rows.get(index);
            Assertions.assertEquals(origin.getInt(0), result.getInt(0));

            // int[]
            Assertions.assertEquals(origin.getArray(1).getInt(0), result.getArray(1).getInt(0));
            Assertions.assertEquals(origin.getArray(1).getInt(1), result.getArray(1).getInt(1));

            // int[][]
            Assertions.assertEquals(
                    origin.getArray(2).getArray(0).getInt(0),
                    result.getArray(2).getArray(0).getInt(0));
            Assertions.assertEquals(
                    origin.getArray(2).getArray(0).getInt(1),
                    result.getArray(2).getArray(0).getInt(1));
            Assertions.assertTrue(result.getArray(2).getArray(0).isNullAt(2));

            Assertions.assertEquals(
                    origin.getArray(2).getArray(1).getInt(0),
                    result.getArray(2).getArray(1).getInt(0));
            Assertions.assertEquals(
                    origin.getArray(2).getArray(1).getInt(1),
                    result.getArray(2).getArray(1).getInt(1));
            Assertions.assertTrue(result.getArray(2).getArray(1).isNullAt(2));

            Assertions.assertEquals(0, result.getArray(2).getArray(2).size());
            Assertions.assertTrue(result.getArray(2).isNullAt(3));

            // map[]
            Assertions.assertTrue(result.getArray(3).isNullAt(0));
            Assertions.assertFalse(result.getArray(3).getMap(1).keyArray().isNullAt(0));

            Assertions.assertEquals(
                    origin.getArray(3).getMap(1).valueArray().getString(0),
                    result.getArray(3).getMap(1).valueArray().getString(0));

            Map<String, String> originMap = new HashMap<>();
            Map<String, String> resultMap = new HashMap<>();
            fillWithMap(originMap, origin.getArray(3).getMap(2), 0);
            fillWithMap(originMap, origin.getArray(3).getMap(2), 1);
            fillWithMap(resultMap, result.getArray(3).getMap(2), 0);
            fillWithMap(resultMap, result.getArray(3).getMap(2), 1);
            Assertions.assertEquals(originMap, resultMap);

            // row<int>[]
            Assertions.assertEquals(
                    origin.getArray(4).getRow(0, 1).getInt(0),
                    result.getArray(4).getRow(0, 1).getInt(0));
            Assertions.assertEquals(
                    origin.getArray(4).getRow(1, 1).getInt(0),
                    result.getArray(4).getRow(1, 1).getInt(0));

            Assertions.assertEquals(origin.getRow(5, 2).getInt(0), result.getRow(5, 2).getInt(0));
            Assertions.assertEquals(
                    origin.getRow(5, 2).getArray(1).getRow(0, 2).getArray(0).getArray(0).getInt(0),
                    result.getRow(5, 2).getArray(1).getRow(0, 2).getArray(0).getArray(0).getInt(0));
            Assertions.assertEquals(
                    origin.getRow(5, 2).getArray(1).getRow(0, 2).getArray(0).getArray(0).getInt(1),
                    result.getRow(5, 2).getArray(1).getRow(0, 2).getArray(0).getArray(0).getInt(1));
            Assertions.assertTrue(
                    result.getRow(5, 2)
                            .getArray(1)
                            .getRow(0, 2)
                            .getArray(0)
                            .getArray(0)
                            .isNullAt(2));

            Assertions.assertEquals(
                    origin.getRow(5, 2).getArray(1).getRow(0, 2).getArray(0).getArray(1).getInt(0),
                    result.getRow(5, 2).getArray(1).getRow(0, 2).getArray(0).getArray(1).getInt(0));
            Assertions.assertEquals(
                    origin.getRow(5, 2).getArray(1).getRow(0, 2).getArray(0).getArray(1).getInt(1),
                    result.getRow(5, 2).getArray(1).getRow(0, 2).getArray(0).getArray(1).getInt(1));
            Assertions.assertTrue(
                    result.getRow(5, 2)
                            .getArray(1)
                            .getRow(0, 2)
                            .getArray(0)
                            .getArray(1)
                            .isNullAt(2));

            Assertions.assertEquals(
                    0, result.getRow(5, 2).getArray(1).getRow(0, 2).getArray(0).getArray(2).size());
            Assertions.assertTrue(
                    result.getRow(5, 2).getArray(1).getRow(0, 2).getArray(0).isNullAt(3));

            Assertions.assertEquals(
                    origin.getRow(5, 2).getArray(1).getRow(0, 2).getInt(1),
                    result.getRow(5, 2).getArray(1).getRow(0, 2).getInt(1));
            Assertions.assertTrue(result.isNullAt(6));
        }
    }

    private void fillWithMap(Map<String, String> map, InternalMap internalMap, int index) {
        map.put(
                internalMap.keyArray().isNullAt(index)
                        ? null
                        : internalMap.keyArray().getString(index).toString(),
                internalMap.valueArray().isNullAt(index)
                        ? null
                        : internalMap.valueArray().getString(index).toString());
    }
}
