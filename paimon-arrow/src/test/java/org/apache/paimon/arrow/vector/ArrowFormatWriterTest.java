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

package org.apache.paimon.arrow.vector;

import org.apache.paimon.arrow.ArrowBundleRecords;
import org.apache.paimon.arrow.ArrowFieldTypeConversion;
import org.apache.paimon.arrow.converter.Arrow2PaimonVectorConverter;
import org.apache.paimon.arrow.reader.ArrowBatchReader;
import org.apache.paimon.arrow.writer.ArrowFieldWriterFactoryVisitor;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryRowWriter;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.BinaryVector;
import org.apache.paimon.data.Decimal;
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericMap;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalArray;
import org.apache.paimon.data.InternalMap;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.data.columnar.AllNullColumnVector;
import org.apache.paimon.data.columnar.ColumnVector;
import org.apache.paimon.data.columnar.ColumnarRow;
import org.apache.paimon.data.columnar.heap.HeapArrayVector;
import org.apache.paimon.data.columnar.heap.HeapBytesVector;
import org.apache.paimon.data.columnar.heap.HeapIntVector;
import org.apache.paimon.data.columnar.heap.HeapRowVector;
import org.apache.paimon.data.serializer.InternalArraySerializer;
import org.apache.paimon.data.serializer.InternalMapSerializer;
import org.apache.paimon.data.variant.GenericVariant;
import org.apache.paimon.data.variant.PaimonShreddingUtils;
import org.apache.paimon.data.variant.Variant;
import org.apache.paimon.data.variant.VariantCastArgs;
import org.apache.paimon.data.variant.VariantSchema;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.apache.paimon.types.VectorType;
import org.apache.paimon.utils.StringUtils;
import org.apache.paimon.utils.VectorMappingUtils;

import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.OutOfMemoryException;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.FixedSizeBinaryVector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.TimeMicroVector;
import org.apache.arrow.vector.TimeNanoVector;
import org.apache.arrow.vector.TimeSecVector;
import org.apache.arrow.vector.TimeStampNanoTZVector;
import org.apache.arrow.vector.TimeStampNanoVector;
import org.apache.arrow.vector.VarBinaryVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.complex.ListVector;
import org.apache.arrow.vector.complex.MapVector;
import org.apache.arrow.vector.complex.StructVector;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.ThreadLocalRandom;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Test for {@link org.apache.paimon.arrow.vector.ArrowFormatWriter}. */
public class ArrowFormatWriterTest {

    private static final Random RND = ThreadLocalRandom.current();
    private static final boolean[] NULLABLE;
    private static final RowType PRIMITIVE_TYPE;

    static {
        int cnt = 18;
        NULLABLE = new boolean[cnt];
        for (int i = 0; i < cnt; i++) {
            NULLABLE[i] = RND.nextBoolean();
        }

        List<DataField> dataFields = new ArrayList<>();
        dataFields.add(new DataField(0, "char", DataTypes.CHAR(10).copy(NULLABLE[0])));
        dataFields.add(new DataField(1, "varchar", DataTypes.VARCHAR(20).copy(NULLABLE[1])));
        dataFields.add(new DataField(2, "boolean", DataTypes.BOOLEAN().copy(NULLABLE[2])));
        dataFields.add(new DataField(3, "binary", DataTypes.BINARY(10).copy(NULLABLE[3])));
        dataFields.add(new DataField(4, "varbinary", DataTypes.VARBINARY(20).copy(NULLABLE[4])));
        dataFields.add(new DataField(5, "decimal1", DataTypes.DECIMAL(2, 2).copy(NULLABLE[5])));
        dataFields.add(new DataField(6, "decimal2", DataTypes.DECIMAL(38, 2).copy(NULLABLE[6])));
        dataFields.add(new DataField(7, "decimal3", DataTypes.DECIMAL(10, 1).copy(NULLABLE[7])));
        dataFields.add(new DataField(8, "tinyint", DataTypes.TINYINT().copy(NULLABLE[8])));
        dataFields.add(new DataField(9, "smallint", DataTypes.SMALLINT().copy(NULLABLE[9])));
        dataFields.add(new DataField(10, "int", DataTypes.INT().copy(NULLABLE[10])));
        dataFields.add(new DataField(11, "bigint", DataTypes.BIGINT().copy(NULLABLE[11])));
        dataFields.add(new DataField(12, "float", DataTypes.FLOAT().copy(NULLABLE[12])));
        dataFields.add(new DataField(13, "double", DataTypes.DOUBLE().copy(NULLABLE[13])));
        dataFields.add(new DataField(14, "date", DataTypes.DATE().copy(NULLABLE[14])));
        dataFields.add(new DataField(15, "timestamp3", DataTypes.TIMESTAMP(3).copy(NULLABLE[15])));
        dataFields.add(new DataField(16, "timestamp6", DataTypes.TIMESTAMP(6).copy(NULLABLE[16])));
        dataFields.add(
                new DataField(
                        17,
                        "timestampLZ9",
                        DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(9).copy(NULLABLE[17])));
        PRIMITIVE_TYPE = new RowType(dataFields);
    }

    @Test
    public void testWrite() {
        try (ArrowFormatWriter writer = new ArrowFormatWriter(PRIMITIVE_TYPE, 4096, true)) {
            List<InternalRow> list = new ArrayList<>();
            List<InternalRow.FieldGetter> fieldGetters = new ArrayList<>();

            for (int i = 0; i < PRIMITIVE_TYPE.getFieldCount(); i++) {
                fieldGetters.add(InternalRow.createFieldGetter(PRIMITIVE_TYPE.getTypeAt(i), i));
            }
            for (int i = 0; i < 1000; i++) {
                list.add(GenericRow.of(randomRowValues(null)));
            }

            list.forEach(writer::write);

            writer.flush();
            VectorSchemaRoot vectorSchemaRoot = writer.getVectorSchemaRoot();

            ArrowBatchReader arrowBatchReader = new ArrowBatchReader(PRIMITIVE_TYPE, true);
            Iterable<InternalRow> rows = arrowBatchReader.readBatch(vectorSchemaRoot);

            Iterator<InternalRow> iterator = rows.iterator();
            for (int i = 0; i < 1000; i++) {
                InternalRow actual = iterator.next();
                InternalRow expectec = list.get(i);

                for (InternalRow.FieldGetter fieldGetter : fieldGetters) {
                    assertThat(fieldGetter.getFieldOrNull(actual))
                            .isEqualTo(fieldGetter.getFieldOrNull(expectec));
                }
            }
            vectorSchemaRoot.close();
        }
    }

    @Test
    public void testFlushAllocatesChildOffsetBuffersWithoutValues() {
        RowType rowType =
                RowType.of(
                        DataTypes.ARRAY(DataTypes.STRING()),
                        DataTypes.ARRAY(DataTypes.ARRAY(DataTypes.INT())));
        try (ArrowFormatWriter writer = new ArrowFormatWriter(rowType, 16, true)) {
            VectorSchemaRoot root = writer.getVectorSchemaRoot();
            VarCharVector strings =
                    (VarCharVector) ((ListVector) root.getVector(0)).getDataVector();
            ListVector arrays = (ListVector) ((ListVector) root.getVector(1)).getDataVector();
            for (int batch = 0; batch < 2; batch++) {
                writer.write(
                        GenericRow.of(
                                new GenericArray(new Object[0]), new GenericArray(new Object[0])));
                writer.write(GenericRow.of(null, null));
                writer.flush();

                assertThat(strings.getOffsetBuffer().capacity()).isPositive();
                assertThat(arrays.getOffsetBuffer().capacity()).isPositive();

                root.clear();
                writer.reset();
            }
        }
    }

    @Test
    public void testDecimal256RoundTrip() {
        RowType rowType = RowType.of(DataTypes.DECIMAL(76, 38));
        BigDecimal value = BigDecimal.ONE.scaleByPowerOfTen(-38).subtract(BigDecimal.TEN.pow(38));
        try (ArrowFormatWriter writer = new ArrowFormatWriter(rowType, 16, true);
                ArrowFormatWriter columnWriter = new ArrowFormatWriter(rowType, 16, true)) {
            writer.write(GenericRow.of(Decimal.fromBigDecimal(value, 76, 38)));
            writer.write(GenericRow.of((Object) null));
            writer.flush();
            FieldVector vector = writer.getVectorSchemaRoot().getVector(0);
            assertThat(vector.getField().getType()).isEqualTo(new ArrowType.Decimal(76, 38, 256));
            assertThat(vector.getObject(0)).isEqualTo(value);

            ColumnVector column =
                    Arrow2PaimonVectorConverter.construct(rowType.getTypeAt(0))
                            .convertVector(vector);
            columnWriter.write(new ColumnVector[] {column}, null, 0, 2);
            columnWriter.flush();
            Iterator<InternalRow> rows =
                    new ArrowBatchReader(rowType, true)
                            .readBatch(columnWriter.getVectorSchemaRoot())
                            .iterator();
            assertThat(rows.next().getDecimal(0, 76, 38).toBigDecimal()).isEqualTo(value);
            assertThat(rows.next().isNullAt(0)).isTrue();
        }
    }

    @Test
    public void testWritePreEpochSecondPrecisionTimestamp() {
        RowType rowType =
                RowType.of(DataTypes.TIMESTAMP(0), DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(0));
        try (ArrowFormatWriter writer = new ArrowFormatWriter(rowType, 16, true)) {
            // 1969-12-31T23:59:59.500, i.e. 500 millis before the epoch
            Timestamp preEpoch = Timestamp.fromEpochMillis(-500);
            writer.write(GenericRow.of(preEpoch, preEpoch));
            writer.flush();

            VectorSchemaRoot vectorSchemaRoot = writer.getVectorSchemaRoot();
            ArrowBatchReader arrowBatchReader = new ArrowBatchReader(rowType, true);
            InternalRow row = arrowBatchReader.readBatch(vectorSchemaRoot).iterator().next();

            // sub-second millis must be truncated towards negative infinity, not towards zero
            assertThat(row.getTimestamp(0, 0).toString()).isEqualTo("1969-12-31T23:59:59");
            assertThat(row.getTimestamp(1, 0).toString()).isEqualTo("1969-12-31T23:59:59");
        }
    }

    @Test
    public void testMissingMapColumnVectorizedRoundTrip() {
        RowType inputRowType = RowType.builder().field("id", DataTypes.INT()).build();
        RowType projectedRowType =
                RowType.builder()
                        .field("id", DataTypes.INT())
                        .field("map", DataTypes.MAP(DataTypes.STRING(), DataTypes.INT()))
                        .build();

        try (ArrowFormatWriter inputWriter = new ArrowFormatWriter(inputRowType, 3, true);
                ArrowFormatWriter outputWriter = new ArrowFormatWriter(projectedRowType, 3, true)) {
            inputWriter.write(GenericRow.of(1));
            inputWriter.write(GenericRow.of(2));
            inputWriter.write(GenericRow.of(3));
            inputWriter.flush();

            ArrowBatchReader reader = new ArrowBatchReader(projectedRowType, true);
            ColumnarRow row =
                    (ColumnarRow)
                            reader.readBatch(inputWriter.getVectorSchemaRoot()).iterator().next();
            assertThat(row.batch().columns[1]).isSameAs(AllNullColumnVector.INSTANCE);

            outputWriter.write(row.batch().columns, null, 0, 3);
            outputWriter.flush();

            VectorSchemaRoot output = outputWriter.getVectorSchemaRoot();
            assertThat(output.getRowCount()).isEqualTo(3);
            IntVector idVector = (IntVector) output.getVector("id");
            assertThat(idVector.get(0)).isEqualTo(1);
            assertThat(idVector.get(1)).isEqualTo(2);
            assertThat(idVector.get(2)).isEqualTo(3);

            MapVector mapVector = (MapVector) output.getVector("map");
            assertThat(mapVector.isNull(0)).isTrue();
            assertThat(mapVector.isNull(1)).isTrue();
            assertThat(mapVector.isNull(2)).isTrue();
            assertThat(mapVector.getDataVector().getValueCount()).isZero();
            assertThat(mapVector.getDataVector().getChildrenFromFields())
                    .allSatisfy(child -> assertThat(child.getValueCount()).isZero());
            mapVector.getDataVector().validateFull();
        }
    }

    @Test
    public void testWriteNullElementInNotNullArrayColumn() {
        // the array column is NOT NULL, but its element type is nullable
        RowType rowType = RowType.of(DataTypes.ARRAY(DataTypes.INT()).notNull());
        try (ArrowFormatWriter writer = new ArrowFormatWriter(rowType, 16, true)) {
            writer.write(GenericRow.of(new GenericArray(new Object[] {1, null, 3})));
            writer.flush();

            VectorSchemaRoot vectorSchemaRoot = writer.getVectorSchemaRoot();
            ArrowBatchReader arrowBatchReader = new ArrowBatchReader(rowType, true);
            InternalRow row = arrowBatchReader.readBatch(vectorSchemaRoot).iterator().next();

            InternalArray array = row.getArray(0);
            assertThat(array.size()).isEqualTo(3);
            assertThat(array.isNullAt(0)).isFalse();
            assertThat(array.getInt(0)).isEqualTo(1);
            assertThat(array.isNullAt(1)).isTrue();
            assertThat(array.isNullAt(2)).isFalse();
            assertThat(array.getInt(2)).isEqualTo(3);
        }
    }

    @Test
    public void testWriteNestedArrayWithDescendingChildOffsets() {
        // nested collections can carry descending physical child offsets, e.g. the outer array
        // points row 0 to child 1 and row 1 to child 0
        RowType rowType = RowType.of(DataTypes.ARRAY(DataTypes.ARRAY(DataTypes.INT())));
        try (ArrowFormatWriter writer = new ArrowFormatWriter(rowType, 16, true)) {
            HeapArrayVector inner = new HeapArrayVector(2, new HeapIntVector(0));
            inner.putOffsetLength(0, 0, 0);
            inner.putOffsetLength(1, 0, 0);
            HeapArrayVector outer = new HeapArrayVector(2, inner);
            outer.putOffsetLength(0, 1, 1);
            outer.putOffsetLength(1, 0, 1);

            writer.write(new ColumnVector[] {outer}, null, 0, 2);
            writer.flush();

            VectorSchemaRoot vectorSchemaRoot = writer.getVectorSchemaRoot();
            assertThat(vectorSchemaRoot.getRowCount()).isEqualTo(2);
            ListVector listVector = (ListVector) vectorSchemaRoot.getFieldVectors().get(0);
            for (int i = 0; i < 2; i++) {
                assertThat(listVector.isNull(i)).isFalse();
                List<?> row = (List<?>) listVector.getObject(i);
                assertThat(row).hasSize(1);
                assertThat((List<?>) row.get(0)).isEmpty();
            }
        }
    }

    @Test
    public void testWriteNestedArrayWithDuplicatedChildOffsets() {
        // two outer rows can reference the same inner array slot, so the child picks are repeated
        RowType rowType = RowType.of(DataTypes.ARRAY(DataTypes.ARRAY(DataTypes.INT())));
        try (ArrowFormatWriter writer = new ArrowFormatWriter(rowType, 16, true)) {
            HeapIntVector data = new HeapIntVector(1);
            data.setInt(0, 42);
            HeapArrayVector inner = new HeapArrayVector(1, data);
            inner.putOffsetLength(0, 0, 1);
            HeapArrayVector outer = new HeapArrayVector(2, inner);
            outer.putOffsetLength(0, 0, 1);
            outer.putOffsetLength(1, 0, 1);

            writer.write(new ColumnVector[] {outer}, null, 0, 2);
            writer.flush();

            VectorSchemaRoot vectorSchemaRoot = writer.getVectorSchemaRoot();
            assertThat(vectorSchemaRoot.getRowCount()).isEqualTo(2);
            ListVector listVector = (ListVector) vectorSchemaRoot.getFieldVectors().get(0);
            for (int i = 0; i < 2; i++) {
                List<?> row = (List<?>) listVector.getObject(i);
                assertThat(row).hasSize(1);
                List<?> innerArray = (List<?>) row.get(0);
                assertThat(innerArray).hasSize(1);
                assertThat(innerArray.get(0)).isEqualTo(42);
            }
        }
    }

    @Test
    public void testWriteNullArrayWithoutChildVector() {
        // the fixed partition vectors don't expose their child vector, so an all-null batch must
        // not look it up
        RowType rowType = RowType.of(DataTypes.ARRAY(DataTypes.INT()));
        BinaryRow partition = new BinaryRow(1);
        BinaryRowWriter partitionWriter = new BinaryRowWriter(partition);
        partitionWriter.setNullAt(0);
        partitionWriter.complete();
        ColumnVector fixed =
                VectorMappingUtils.createFixedVector(rowType.getTypeAt(0), partition, 0);

        try (ArrowFormatWriter writer = new ArrowFormatWriter(rowType, 16, true)) {
            writer.write(new ColumnVector[] {fixed}, null, 0, 2);
            writer.flush();

            ListVector listVector =
                    (ListVector) writer.getVectorSchemaRoot().getFieldVectors().get(0);
            assertThat(listVector.isNull(0)).isTrue();
            assertThat(listVector.isNull(1)).isTrue();
        }

        // an all-empty array batch must not look it up either
        BinaryRow emptyPartition = new BinaryRow(1);
        BinaryRowWriter emptyPartitionWriter = new BinaryRowWriter(emptyPartition);
        emptyPartitionWriter.writeArray(
                0, new GenericArray(new Object[0]), new InternalArraySerializer(DataTypes.INT()));
        emptyPartitionWriter.complete();
        ColumnVector emptyFixed =
                VectorMappingUtils.createFixedVector(rowType.getTypeAt(0), emptyPartition, 0);
        try (ArrowFormatWriter writer = new ArrowFormatWriter(rowType, 16, true)) {
            writer.write(new ColumnVector[] {emptyFixed}, null, 0, 2);
            writer.flush();

            ListVector listVector =
                    (ListVector) writer.getVectorSchemaRoot().getFieldVectors().get(0);
            assertThat(listVector.isNull(0)).isFalse();
            assertThat((List<?>) listVector.getObject(0)).isEmpty();
            assertThat(listVector.isNull(1)).isFalse();
            assertThat((List<?>) listVector.getObject(1)).isEmpty();
        }

        // the same when a selection is supplied but none of the picked arrays has children
        try (ArrowFormatWriter writer = new ArrowFormatWriter(rowType, 16, true)) {
            writer.write(new ColumnVector[] {fixed}, new int[] {0, 0}, 0, 2);
            writer.flush();

            ListVector listVector =
                    (ListVector) writer.getVectorSchemaRoot().getFieldVectors().get(0);
            assertThat(listVector.isNull(0)).isTrue();
            assertThat(listVector.isNull(1)).isTrue();
        }
    }

    @Test
    public void testWriteNullMapWithoutChildVector() {
        // the fixed partition vectors don't expose their children, so an all-null batch must not
        // look them up
        RowType rowType = RowType.of(DataTypes.MAP(DataTypes.INT(), DataTypes.INT()));
        BinaryRow partition = new BinaryRow(1);
        BinaryRowWriter partitionWriter = new BinaryRowWriter(partition);
        partitionWriter.setNullAt(0);
        partitionWriter.complete();
        ColumnVector fixed =
                VectorMappingUtils.createFixedVector(rowType.getTypeAt(0), partition, 0);

        try (ArrowFormatWriter writer = new ArrowFormatWriter(rowType, 16, true)) {
            writer.write(new ColumnVector[] {fixed}, null, 0, 2);
            writer.flush();

            MapVector mapVector = (MapVector) writer.getVectorSchemaRoot().getFieldVectors().get(0);
            assertThat(mapVector.isNull(0)).isTrue();
            assertThat(mapVector.isNull(1)).isTrue();
        }

        // an all-empty map batch must not look it up either
        BinaryRow emptyPartition = new BinaryRow(1);
        BinaryRowWriter emptyPartitionWriter = new BinaryRowWriter(emptyPartition);
        emptyPartitionWriter.writeMap(
                0,
                new GenericMap(Collections.emptyMap()),
                new InternalMapSerializer(DataTypes.INT(), DataTypes.INT()));
        emptyPartitionWriter.complete();
        ColumnVector emptyFixed =
                VectorMappingUtils.createFixedVector(rowType.getTypeAt(0), emptyPartition, 0);
        try (ArrowFormatWriter writer = new ArrowFormatWriter(rowType, 16, true)) {
            writer.write(new ColumnVector[] {emptyFixed}, null, 0, 2);
            writer.flush();

            MapVector mapVector = (MapVector) writer.getVectorSchemaRoot().getFieldVectors().get(0);
            assertThat(mapVector.isNull(0)).isFalse();
            assertThat((List<?>) mapVector.getObject(0)).isEmpty();
            assertThat(mapVector.isNull(1)).isFalse();
            assertThat((List<?>) mapVector.getObject(1)).isEmpty();
        }

        // the same when a selection is supplied but none of the picked maps has entries
        try (ArrowFormatWriter writer = new ArrowFormatWriter(rowType, 16, true)) {
            writer.write(new ColumnVector[] {fixed}, new int[] {0, 0}, 0, 2);
            writer.flush();

            MapVector mapVector = (MapVector) writer.getVectorSchemaRoot().getFieldVectors().get(0);
            assertThat(mapVector.isNull(0)).isTrue();
            assertThat(mapVector.isNull(1)).isTrue();
        }
    }

    @Test
    public void testWriteNullElementInNotNullElementArrayColumn() {
        // the array column is nullable, but its element type is NOT NULL
        RowType rowType = RowType.of(DataTypes.ARRAY(DataTypes.INT().notNull()));
        try (ArrowFormatWriter writer = new ArrowFormatWriter(rowType, 16, true)) {
            InternalRow row = GenericRow.of(new GenericArray(new Object[] {1, null}));
            assertThatThrownBy(() -> writer.write(row))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("expected not null but found null value");
        }
    }

    @Test
    public void testWriteNullValueInNotNullMapColumn() {
        // the map column is NOT NULL, but its value type is nullable
        RowType rowType = RowType.of(DataTypes.MAP(DataTypes.INT(), DataTypes.INT()).notNull());
        try (ArrowFormatWriter writer = new ArrowFormatWriter(rowType, 16, true)) {
            Map<Integer, Integer> map = new HashMap<>();
            map.put(1, null);
            writer.write(GenericRow.of(new GenericMap(map)));
            writer.flush();

            VectorSchemaRoot vectorSchemaRoot = writer.getVectorSchemaRoot();
            ArrowBatchReader arrowBatchReader = new ArrowBatchReader(rowType, true);
            InternalRow row = arrowBatchReader.readBatch(vectorSchemaRoot).iterator().next();

            InternalMap actualMap = row.getMap(0);
            assertThat(actualMap.size()).isEqualTo(1);
            assertThat(actualMap.keyArray().getInt(0)).isEqualTo(1);
            assertThat(actualMap.valueArray().isNullAt(0)).isTrue();
        }
    }

    @Test
    public void testWriteNullKeyInMapColumnFailsLoud() {
        // the map key type is nullable, but the Arrow map key is always NOT NULL by spec, so a null
        // key must fail loud rather than be written into a schema that forbids it
        RowType rowType = RowType.of(DataTypes.MAP(DataTypes.INT(), DataTypes.INT()));
        try (ArrowFormatWriter writer = new ArrowFormatWriter(rowType, 16, true)) {
            Map<Integer, Integer> map = new HashMap<>();
            map.put(null, 1);
            InternalRow row = GenericRow.of(new GenericMap(map));
            assertThatThrownBy(() -> writer.write(row))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("expected not null but found null value");
        }
    }

    @Test
    public void testWriteNullFieldInNotNullNestedRowField() {
        // the row column is nullable, but its nested field is NOT NULL
        RowType rowType =
                RowType.of(DataTypes.ROW(DataTypes.FIELD(0, "a", DataTypes.INT().notNull())));
        try (ArrowFormatWriter writer = new ArrowFormatWriter(rowType, 16, true)) {
            InternalRow row = GenericRow.of(GenericRow.of((Object) null));
            assertThatThrownBy(() -> writer.write(row))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("expected not null but found null value");
        }
    }

    @Test
    public void testWriteVector() {
        RowType rowType =
                new RowType(
                        Arrays.asList(
                                new DataField(0, "id", DataTypes.INT()),
                                new DataField(1, "embed", DataTypes.VECTOR(3, DataTypes.FLOAT()))));
        float[] values = new float[] {1.0f, 2.0f, 3.0f};
        try (ArrowFormatWriter writer = new ArrowFormatWriter(rowType, 16, true)) {
            writer.write(GenericRow.of(1, BinaryVector.fromPrimitiveArray(values)));

            writer.flush();
            VectorSchemaRoot vectorSchemaRoot = writer.getVectorSchemaRoot();

            ArrowBatchReader arrowBatchReader = new ArrowBatchReader(rowType, true);
            Iterable<InternalRow> rows = arrowBatchReader.readBatch(vectorSchemaRoot);

            Iterator<InternalRow> iterator = rows.iterator();
            InternalRow row = iterator.next();

            assertThat(row.getInt(0)).isEqualTo(1);
            assertThat(row.getVector(1).toFloatArray()).isEqualTo(values);
            vectorSchemaRoot.close();
        }
    }

    @Test
    public void testWriteVectorWithNulls() {
        // Arrow2ColumnarVecFactory needs to handle bit-level checks on the validity buffer.
        // Different lengths can cover validation across multiple bytes.
        for (int length = 1; length <= 18; ++length) {
            VectorType vectorType = DataTypes.VECTOR(length, DataTypes.FLOAT());
            RowType rowType =
                    new RowType(
                            Arrays.asList(
                                    new DataField(0, "id", DataTypes.INT()),
                                    new DataField(1, "embed", vectorType)));
            float[] values = new float[length];
            for (int i = 0; i < length; ++i) {
                values[i] = RND.nextInt(256);
            }
            try (ArrowFormatWriter writer = new ArrowFormatWriter(rowType, 1024, true)) {
                writer.write(GenericRow.of(1, BinaryVector.fromPrimitiveArray(values)));
                writer.write(GenericRow.of(2, null));
                writer.write(GenericRow.of(3, BinaryVector.fromPrimitiveArray(values)));
                writer.write(GenericRow.of(4, null));

                writer.flush();
                VectorSchemaRoot vectorSchemaRoot = writer.getVectorSchemaRoot();

                ArrowBatchReader arrowBatchReader = new ArrowBatchReader(rowType, true);
                Iterable<InternalRow> rows = arrowBatchReader.readBatch(vectorSchemaRoot);
                Iterator<InternalRow> iterator = rows.iterator();

                {
                    InternalRow row = iterator.next();
                    assertThat(row.getInt(0)).isEqualTo(1);
                    assertThat(row.isNullAt(1)).isEqualTo(false);
                    assertThat(row.getVector(1).toFloatArray()).isEqualTo(values);
                }
                {
                    InternalRow row = iterator.next();
                    assertThat(row.getInt(0)).isEqualTo(2);
                    assertThat(row.isNullAt(1)).isEqualTo(true);
                }
                {
                    InternalRow row = iterator.next();
                    assertThat(row.getInt(0)).isEqualTo(3);
                    assertThat(row.isNullAt(1)).isEqualTo(false);
                    assertThat(row.getVector(1).toFloatArray()).isEqualTo(values);
                }
                {
                    InternalRow row = iterator.next();
                    assertThat(row.getInt(0)).isEqualTo(4);
                    assertThat(row.isNullAt(1)).isEqualTo(true);
                }
                vectorSchemaRoot.close();
            }
        }
    }

    @Test
    public void testWriteVariant() {
        RowType rowType = new RowType(Arrays.asList(new DataField(0, "v", DataTypes.VARIANT())));
        GenericVariant expected = GenericVariant.fromJson("{\"a\": 1, \"b\": \"x\"}");
        Variant variant = new BufferOnlyVariant(expected);
        try (ArrowFormatWriter writer = new ArrowFormatWriter(rowType, 16, true)) {
            writer.write(GenericRow.of(variant));
            writer.flush();

            StructVector variantVector = (StructVector) writer.getVectorSchemaRoot().getVector("v");
            assertThat(variantVector.isNull(0)).isFalse();
            VarBinaryVector valueVector = (VarBinaryVector) variantVector.getChild(Variant.VALUE);
            VarBinaryVector metadataVector =
                    (VarBinaryVector) variantVector.getChild(Variant.METADATA);
            assertThat(valueVector.getObject(0)).isEqualTo(expected.value());
            assertThat(metadataVector.getObject(0)).isEqualTo(expected.metadata());
        }
    }

    @Test
    public void testReadVariantUsesArrowBuffers() {
        RowType rowType = new RowType(Arrays.asList(new DataField(0, "v", DataTypes.VARIANT())));
        GenericVariant prefix = GenericVariant.fromJson("null");
        GenericVariant expected = GenericVariant.fromJson("{\"a\": 1, \"b\": \"x\"}");
        try (ArrowFormatWriter writer = new ArrowFormatWriter(rowType, 16, true)) {
            writer.write(GenericRow.of(prefix));
            writer.write(GenericRow.of(expected));
            writer.flush();

            Iterator<InternalRow> rows =
                    new ArrowBatchReader(rowType, true)
                            .readBatch(writer.getVectorSchemaRoot())
                            .iterator();
            rows.next();
            Variant actual = rows.next().getVariant(0);

            assertThat(actual).isInstanceOf(GenericVariant.class);
            assertThat(actual.valueBuffer().isDirect()).isTrue();
            assertThat(actual.metadataBuffer().isDirect()).isTrue();
            assertThat(actual.value()).isEqualTo(expected.value());
            assertThat(actual.metadata()).isEqualTo(expected.metadata());
        }
    }

    @Test
    public void testWriteColumnarInput() {
        RowType rowType = new RowType(Arrays.asList(new DataField(0, "v", DataTypes.VARIANT())));
        GenericVariant variant = GenericVariant.fromJson("{\"a\": 1, \"b\": \"x\"}");
        GenericVariant prefix = GenericVariant.fromJson("null");
        HeapBytesVector values = new HeapBytesVector(2);
        values.appendByteArray(prefix.value(), 0, prefix.value().length);
        values.appendByteArray(variant.value(), 0, variant.value().length);
        HeapBytesVector metadata = new HeapBytesVector(2);
        metadata.appendByteArray(prefix.metadata(), 0, prefix.metadata().length);
        metadata.appendByteArray(variant.metadata(), 0, variant.metadata().length);
        HeapRowVector columnarVariant = new HeapRowVector(2, values, metadata);
        columnarVariant.appendRow();
        columnarVariant.appendRow();

        try (ArrowFormatWriter writer = new ArrowFormatWriter(rowType, 16, true)) {
            writer.write(new ColumnVector[] {columnarVariant}, null, 1, 1);
            writer.flush();

            StructVector variantVector = (StructVector) writer.getVectorSchemaRoot().getVector("v");
            assertThat(variantVector.isNull(0)).isFalse();
            assertThat(((VarBinaryVector) variantVector.getChild(Variant.VALUE)).getObject(0))
                    .isEqualTo(variant.value());
            assertThat(((VarBinaryVector) variantVector.getChild(Variant.METADATA)).getObject(0))
                    .isEqualTo(variant.metadata());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testColumnStringSlicesAvoidMaterializingByteArrays(boolean selected) {
        HeapBytesVector values =
                new HeapBytesVector(5) {
                    @Override
                    public Bytes getBytes(int row) {
                        Bytes bytes = super.getBytes(row);
                        return new Bytes(bytes.data, bytes.offset, bytes.len) {
                            @Override
                            public byte[] getBytes() {
                                throw new AssertionError("String slices must not be materialized");
                            }
                        };
                    }
                };
        String[] strings = {"prefix", "alpha", null, "gamma", ""};
        for (int i = 0; i < strings.length; i++) {
            if (strings[i] == null) {
                values.setNullAt(i);
            } else {
                byte[] bytes = strings[i].getBytes(StandardCharsets.UTF_8);
                values.putByteArray(i, bytes, 0, bytes.length);
            }
        }
        RowType rowType = RowType.builder().field("s", DataTypes.STRING()).build();
        try (ArrowFormatWriter writer = new ArrowFormatWriter(rowType, 16, true)) {
            writer.write(
                    new ColumnVector[] {values},
                    selected ? new int[] {0, 3, 1, 3, 2, 4} : null,
                    1,
                    selected ? 5 : 4);
            writer.flush();
            List<String> actual = new ArrayList<>();
            for (InternalRow row :
                    new ArrowBatchReader(rowType, true).readBatch(writer.getVectorSchemaRoot())) {
                actual.add(row.isNullAt(0) ? null : row.getString(0).toString());
            }
            if (selected) {
                assertThat(actual).containsExactly("gamma", "alpha", "gamma", null, "");
            } else {
                assertThat(actual).containsExactly("alpha", null, "gamma", "");
            }
        }
    }

    @Test
    public void testWriteColumnarInputWithTwoFieldShreddingSchema() {
        RowType rowType = new RowType(Arrays.asList(new DataField(0, "v", DataTypes.VARIANT())));
        RowType shreddingSchemas =
                new RowType(
                        Arrays.asList(
                                new DataField(
                                        0,
                                        "v",
                                        PaimonShreddingUtils.variantShreddingSchema(
                                                DataTypes.VARIANT()))));
        GenericVariant expected = GenericVariant.fromJson("{\"a\": 1, \"b\": \"x\"}");
        HeapBytesVector values = new HeapBytesVector(1);
        values.appendByteArray(expected.value(), 0, expected.value().length);
        HeapBytesVector metadata = new HeapBytesVector(1);
        metadata.appendByteArray(expected.metadata(), 0, expected.metadata().length);
        HeapRowVector columnarVariant = new HeapRowVector(1, values, metadata);
        columnarVariant.appendRow();

        try (ArrowFormatWriter writer =
                new ArrowFormatWriter(rowType, 16, true, null, shreddingSchemas)) {
            writer.write(new ColumnVector[] {columnarVariant}, null, 0, 1);
            writer.flush();

            RowType physicalVariantType = (RowType) shreddingSchemas.getTypeAt(0);
            VariantSchema variantSchema =
                    PaimonShreddingUtils.buildVariantSchema(physicalVariantType);
            Iterator<InternalRow> physicalRows =
                    new ArrowBatchReader(shreddingSchemas, true)
                            .readBatch(writer.getVectorSchemaRoot())
                            .iterator();
            Variant actual =
                    PaimonShreddingUtils.assembleVariant(
                            physicalRows.next().getRow(0, physicalVariantType.getFieldCount()),
                            variantSchema);
            assertThat(actual.toJson()).isEqualTo(expected.toJson());

            assertThatThrownBy(
                            () ->
                                    new ArrowBatchReader(rowType, true)
                                            .readBatch(writer.getVectorSchemaRoot()))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("raw Variant Arrow layout");
        }
    }

    private static class BufferOnlyVariant implements Variant {

        private final GenericVariant delegate;

        private BufferOnlyVariant(GenericVariant delegate) {
            this.delegate = delegate;
        }

        @Override
        public byte[] metadata() {
            throw new AssertionError("Arrow writer should consume metadataBuffer");
        }

        @Override
        public ByteBuffer metadataBuffer() {
            return delegate.metadataBuffer();
        }

        @Override
        public byte[] value() {
            throw new AssertionError("Arrow writer should consume valueBuffer");
        }

        @Override
        public ByteBuffer valueBuffer() {
            return delegate.valueBuffer();
        }

        @Override
        public String toJson(ZoneId zoneId) {
            return delegate.toJson(zoneId);
        }

        @Override
        public Object variantGet(String path, DataType dataType, VariantCastArgs castArgs) {
            return delegate.variantGet(path, dataType, castArgs);
        }

        @Override
        public long sizeInBytes() {
            return delegate.sizeInBytes();
        }

        @Override
        public Variant copy() {
            return delegate.copy();
        }
    }

    @Test
    public void testWriteVariantWithShreddingSchema() {
        RowType rowType = new RowType(Arrays.asList(new DataField(0, "v", DataTypes.VARIANT())));
        RowType expectedSchema =
                DataTypes.ROW(
                        DataTypes.FIELD(0, "a", DataTypes.INT()),
                        DataTypes.FIELD(1, "b", DataTypes.STRING()));
        RowType shreddingSchemas =
                new RowType(
                        Arrays.asList(
                                new DataField(
                                        0,
                                        "v",
                                        PaimonShreddingUtils.variantShreddingSchema(
                                                expectedSchema))));
        GenericVariant mixed = GenericVariant.fromJson("{\"a\":1,\"b\":\"x\",\"c\":3}");
        GenericVariant fullyTyped = GenericVariant.fromJson("{\"a\":2,\"b\":\"y\"}");

        try (ArrowFormatWriter writer =
                new ArrowFormatWriter(rowType, 16, true, null, shreddingSchemas)) {
            writer.write(GenericRow.of(new BufferOnlyVariant(mixed)));
            writer.write(GenericRow.of(new BufferOnlyVariant(fullyTyped)));
            writer.flush();

            StructVector variantVector = (StructVector) writer.getVectorSchemaRoot().getVector("v");
            assertThat(variantVector.isNull(0)).isFalse();
            assertThat(variantVector.getChild(PaimonShreddingUtils.TYPED_VALUE_FIELD_NAME))
                    .isNotNull();

            RowType physicalVariantType = (RowType) shreddingSchemas.getTypeAt(0);
            VariantSchema variantSchema =
                    PaimonShreddingUtils.buildVariantSchema(physicalVariantType);
            ArrowBatchReader reader = new ArrowBatchReader(shreddingSchemas, true);
            Iterator<InternalRow> rows = reader.readBatch(writer.getVectorSchemaRoot()).iterator();
            assertThat(
                            PaimonShreddingUtils.assembleVariant(
                                            rows.next()
                                                    .getRow(0, physicalVariantType.getFieldCount()),
                                            variantSchema)
                                    .toJson())
                    .isEqualTo(mixed.toJson());
            assertThat(
                            PaimonShreddingUtils.assembleVariant(
                                            rows.next()
                                                    .getRow(0, physicalVariantType.getFieldCount()),
                                            variantSchema)
                                    .toJson())
                    .isEqualTo(fullyTyped.toJson());

            ArrowBatchReader readerWithoutShreddingSchema = new ArrowBatchReader(rowType, true);
            assertThatThrownBy(
                            () ->
                                    readerWithoutShreddingSchema
                                            .readBatch(writer.getVectorSchemaRoot())
                                            .iterator()
                                            .next()
                                            .getVariant(0))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("shredding read plan");
        }
    }

    @Test
    public void testReadWithSchemaMessUp() {
        try (ArrowFormatWriter writer = new ArrowFormatWriter(PRIMITIVE_TYPE, 4096, true)) {
            List<InternalRow> list = new ArrayList<>();
            List<InternalRow.FieldGetter> fieldGetters = new ArrayList<>();

            for (int i = 0; i < PRIMITIVE_TYPE.getFieldCount(); i++) {
                fieldGetters.add(InternalRow.createFieldGetter(PRIMITIVE_TYPE.getTypeAt(i), i));
            }
            for (int i = 0; i < 1000; i++) {
                list.add(GenericRow.of(randomRowValues(null)));
            }

            list.forEach(writer::write);

            writer.flush();
            VectorSchemaRoot vectorSchemaRoot = writer.getVectorSchemaRoot();

            // mess up the fields
            List<FieldVector> vectors = vectorSchemaRoot.getFieldVectors();
            FieldVector vector0 = vectors.get(0);
            for (int i = 0; i < vectors.size() - 1; i++) {
                vectors.set(i, vectors.get(i + 1));
            }
            vectors.set(vectors.size() - 1, vector0);

            ArrowBatchReader arrowBatchReader = new ArrowBatchReader(PRIMITIVE_TYPE, true);
            Iterable<InternalRow> rows = arrowBatchReader.readBatch(new VectorSchemaRoot(vectors));

            Iterator<InternalRow> iterator = rows.iterator();
            for (int i = 0; i < 1000; i++) {
                InternalRow actual = iterator.next();
                InternalRow expectec = list.get(i);

                for (InternalRow.FieldGetter fieldGetter : fieldGetters) {
                    assertThat(fieldGetter.getFieldOrNull(actual))
                            .isEqualTo(fieldGetter.getFieldOrNull(expectec));
                }
            }
            vectorSchemaRoot.close();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testWriteWithMemoryLimit(boolean limitMemory) {
        RowType rowType =
                new RowType(
                        Arrays.asList(
                                new DataField(0, "f0", DataTypes.BYTES()),
                                new DataField(1, "f1", DataTypes.BYTES())));
        Long memoryLimit = limitMemory ? 100 * 1024 * 1024L : null;
        try (ArrowFormatWriter writer = new ArrowFormatWriter(rowType, 4096, true, memoryLimit)) {

            GenericRow genericRow = new GenericRow(2);
            genericRow.setField(0, randomBytes(1024 * 1024, 1024 * 1024));
            genericRow.setField(1, randomBytes(1024 * 1024, 1024 * 1024));

            // normal write
            for (int i = 0; i < 200; i++) {
                boolean success = writer.write(genericRow);
                if (!success) {
                    writer.flush();
                    writer.reset();
                    writer.write(genericRow);
                }
            }
            writer.reset();

            if (limitMemory) {
                for (int i = 0; i < 64; i++) {
                    assertThat(writer.write(genericRow)).isTrue();
                }
                assertThat(writer.write(genericRow)).isFalse();
            }
            writer.reset();

            // Write batch records
            for (int i = 0; i < 2000; i++) {
                boolean success = writer.write(genericRow);
                if (!success) {
                    writer.flush();
                    writer.reset();
                    writer.write(genericRow);
                }
            }

            if (limitMemory) {
                assertThat(writer.memoryUsed()).isLessThan(memoryLimit);
                assertThat(writer.getAllocator().getAllocatedMemory())
                        .isGreaterThan(memoryLimit)
                        .isLessThan(2 * memoryLimit);
            }
        }
    }

    @Test
    public void testArrowBundleRecords() {
        try (ArrowFormatWriter writer = new ArrowFormatWriter(PRIMITIVE_TYPE, 4096, true)) {
            List<InternalRow> list = new ArrayList<>();
            List<InternalRow.FieldGetter> fieldGetters = new ArrayList<>();

            for (int i = 0; i < PRIMITIVE_TYPE.getFieldCount(); i++) {
                fieldGetters.add(InternalRow.createFieldGetter(PRIMITIVE_TYPE.getTypeAt(i), i));
            }
            for (int i = 0; i < 1000; i++) {
                list.add(GenericRow.of(randomRowValues(null)));
            }

            list.forEach(writer::write);

            writer.flush();
            VectorSchemaRoot vectorSchemaRoot = writer.getVectorSchemaRoot();

            Iterator<InternalRow> iterator =
                    new ArrowBundleRecords(vectorSchemaRoot, PRIMITIVE_TYPE, true).iterator();
            for (int i = 0; i < 1000; i++) {
                InternalRow actual = iterator.next();
                InternalRow expectec = list.get(i);

                for (InternalRow.FieldGetter fieldGetter : fieldGetters) {
                    assertThat(fieldGetter.getFieldOrNull(actual))
                            .isEqualTo(fieldGetter.getFieldOrNull(expectec));
                }
            }
            vectorSchemaRoot.close();
        }
    }

    @Test
    public void testArrowBundleRecordsWithTimeAndFixedBinaryVectors() {
        // Arrow batches from external producers may use these vector types even though Paimon's
        // Arrow writer currently defaults to TimeMilliVector and VarBinaryVector.
        RowType rowType =
                RowType.of(
                        new DataField(0, "time_sec", DataTypes.TIME(0)),
                        new DataField(1, "time_micro", DataTypes.TIME(6)),
                        new DataField(2, "time_nano", DataTypes.TIME(9)),
                        new DataField(3, "fixed_binary", DataTypes.BINARY(3)));

        try (RootAllocator allocator = new RootAllocator()) {
            TimeSecVector timeSecVector = new TimeSecVector("time_sec", allocator);
            timeSecVector.allocateNew(1);
            timeSecVector.setSafe(0, 12);
            timeSecVector.setValueCount(1);

            TimeMicroVector timeMicroVector = new TimeMicroVector("time_micro", allocator);
            timeMicroVector.allocateNew(1);
            timeMicroVector.setSafe(0, 12345678L);
            timeMicroVector.setValueCount(1);

            TimeNanoVector timeNanoVector = new TimeNanoVector("time_nano", allocator);
            timeNanoVector.allocateNew(1);
            timeNanoVector.setSafe(0, 12345678901L);
            timeNanoVector.setValueCount(1);

            byte[] binary = new byte[] {1, 2, 3};
            FixedSizeBinaryVector fixedBinaryVector =
                    new FixedSizeBinaryVector("fixed_binary", allocator, binary.length);
            fixedBinaryVector.allocateNew(1);
            fixedBinaryVector.setSafe(0, binary);
            fixedBinaryVector.setValueCount(1);

            List<FieldVector> vectors =
                    Arrays.asList(
                            timeSecVector, timeMicroVector, timeNanoVector, fixedBinaryVector);
            try (VectorSchemaRoot vectorSchemaRoot = new VectorSchemaRoot(vectors)) {
                vectorSchemaRoot.setRowCount(1);

                Iterator<InternalRow> iterator =
                        new ArrowBundleRecords(vectorSchemaRoot, rowType, true).iterator();
                InternalRow row = iterator.next();
                assertThat(row.getInt(0)).isEqualTo(12000);
                assertThat(row.getInt(1)).isEqualTo(12345);
                assertThat(row.getInt(2)).isEqualTo(12345);
                assertThat(row.getBinary(3)).containsExactly(binary);
            }
        }
    }

    @Test
    public void testArrowBundleRecordsWithPreEpochNanoTimestamps() {
        RowType rowType =
                RowType.of(
                        new DataField(0, "ts_nano", DataTypes.TIMESTAMP(9)),
                        new DataField(
                                1, "ts_ltz_nano", DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(9)));

        // 1969-12-31T23:59:59.999999999, i.e. one nanosecond before the epoch
        long nanos = -1L;

        try (RootAllocator allocator = new RootAllocator()) {
            TimeStampNanoVector tsVector = new TimeStampNanoVector("ts_nano", allocator);
            tsVector.allocateNew(1);
            tsVector.setSafe(0, nanos);
            tsVector.setValueCount(1);

            TimeStampNanoTZVector tsLtzVector =
                    new TimeStampNanoTZVector("ts_ltz_nano", allocator, "UTC");
            tsLtzVector.allocateNew(1);
            tsLtzVector.setSafe(0, nanos);
            tsLtzVector.setValueCount(1);

            List<FieldVector> vectors = Arrays.asList(tsVector, tsLtzVector);
            try (VectorSchemaRoot vectorSchemaRoot = new VectorSchemaRoot(vectors)) {
                vectorSchemaRoot.setRowCount(1);

                Iterator<InternalRow> iterator =
                        new ArrowBundleRecords(vectorSchemaRoot, rowType, true).iterator();
                InternalRow row = iterator.next();
                Timestamp expected = Timestamp.fromEpochMillis(-1, 999_999);
                assertThat(row.getTimestamp(0, 9)).isEqualTo(expected);
                assertThat(row.getTimestamp(1, 9)).isEqualTo(expected);
            }
        }
    }

    @Test
    public void testCWriter() {
        try (ArrowFormatCWriter writer = new ArrowFormatCWriter(PRIMITIVE_TYPE, 4096, true)) {
            writeAndCheck(writer);
        }
    }

    @Test
    public void testWriterClosesExternalAllocatorByDefault() {
        CloseCountingRootAllocator allocator = new CloseCountingRootAllocator();
        try {
            ArrowFormatWriter writer =
                    new ArrowFormatWriter(PRIMITIVE_TYPE, 4096, true, allocator, null);
            writer.close();
            assertThat(allocator.closeCount()).isEqualTo(1);
        } finally {
            if (allocator.closeCount() == 0) {
                allocator.close();
            }
        }
    }

    @Test
    public void testWriterWithBorrowedAllocatorDoesNotCloseAllocator() {
        CloseCountingRootAllocator allocator = new CloseCountingRootAllocator();
        try {
            ArrowFormatWriter writer =
                    ArrowFormatWriter.forBorrowedAllocator(
                            PRIMITIVE_TYPE, 4096, true, allocator, null);
            writer.close();
            assertThat(allocator.closeCount()).isZero();
        } finally {
            allocator.close();
        }
    }

    @Test
    public void testArrowBundleSchemaCompatibilityIgnoresFieldDescription() {
        RowType writerType = RowType.builder().field("value", DataTypes.INT()).build();
        RowType bundleType =
                RowType.builder().field("value", DataTypes.INT(), "different description").build();

        try (ArrowFormatWriter writer = new ArrowFormatWriter(writerType, 1, true)) {
            assertThat(
                            writer.isArrowBundleSchemaCompatible(
                                    new ArrowBundleRecords(
                                            writer.getVectorSchemaRoot(), bundleType, true)))
                    .isTrue();
        }
    }

    @Test
    public void testArrowBundleSchemaCompatibilityRequiresLogicalType() {
        RowType writerType = RowType.builder().field("value", DataTypes.VARCHAR(10)).build();
        RowType bundleType = RowType.builder().field("value", DataTypes.CHAR(10)).build();

        try (ArrowFormatWriter writer = new ArrowFormatWriter(writerType, 1, true)) {
            assertThat(
                            writer.isArrowBundleSchemaCompatible(
                                    new ArrowBundleRecords(
                                            writer.getVectorSchemaRoot(), bundleType, true)))
                    .isFalse();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testWriteWithExternalAllocator(boolean allocationFailed) {
        long maxAllocation = allocationFailed ? 1024L : Long.MAX_VALUE;
        try (RootAllocator rootAllocator = new RootAllocator();
                BufferAllocator allocator =
                        rootAllocator.newChildAllocator("paimonWriter", 0, maxAllocation);
                ArrowFormatCWriter writer =
                        new ArrowFormatCWriter(PRIMITIVE_TYPE, 4096, true, allocator)) {
            writeAndCheck(writer);
        } catch (OutOfMemoryException e) {
            if (!allocationFailed) {
                throw e;
            }
        }
    }

    @Test
    public void testArrowFormatCWriterWithEmptySchema() {
        RowType emptyschema = new RowType(new ArrayList<>());

        try (RootAllocator rootAllocator = new RootAllocator();
                BufferAllocator allocator =
                        rootAllocator.newChildAllocator("paimonWriter", 0, Long.MAX_VALUE);
                ArrowFormatCWriter writer =
                        new ArrowFormatCWriter(emptyschema, 4096, true, allocator)) {
            for (int i = 0; i < 100; i++) {
                writer.write(GenericRow.of());
            }
            writer.flush();
            ArrowCStruct cStruct = writer.toCStruct();
            assertThat(cStruct).isNotNull();
            writer.release();
        }
    }

    @Test
    public void testWriteArrayMapTwice() {
        try (ArrowFormatWriter arrowFormatWriter =
                new ArrowFormatWriter(
                        RowType.of(
                                DataTypes.ARRAY(
                                        DataTypes.MAP(DataTypes.STRING(), DataTypes.STRING()))),
                        1,
                        true)) {
            writeAndCheckArrayMap(arrowFormatWriter);
            writeAndCheckArrayMap(arrowFormatWriter);
        }
    }

    @Test
    public void testCustomArrowFormatCWriter() {
        // Create custom field type visitor that converts decimals to binary
        ArrowFieldTypeConversion.ArrowFieldTypeVisitor customFieldTypeVisitor =
                new CustomDecimalArrowConversion.CustomArrowFieldTypeFactory();

        // Create custom field writer factory visitor for decimal to binary conversion
        ArrowFieldWriterFactoryVisitor customFieldWriterVisitor =
                new CustomDecimalArrowConversion.CustomArrowFieldWriterFactory();

        // Create custom vector converter visitor for binary to decimal conversion
        Arrow2PaimonVectorConverter.Arrow2PaimonVectorConvertorVisitor customConverterVisitor =
                new CustomDecimalArrowConversion.CustomArrow2PaimonVectorConvertorVisitor();

        try (RootAllocator allocator = new RootAllocator()) {
            // Create writer with custom visitors
            try (ArrowFormatCWriter writer =
                    new ArrowFormatCWriter(
                            new ArrowFormatWriter(
                                    PRIMITIVE_TYPE,
                                    4096,
                                    true,
                                    allocator,
                                    null,
                                    null,
                                    customFieldTypeVisitor,
                                    customFieldWriterVisitor))) {
                writeAndCheckCustom(writer, customConverterVisitor);
            }
        }
    }

    private void writeAndCheckArrayMap(ArrowFormatWriter arrowFormatWriter) {
        GenericRow genericRow = new GenericRow(1);
        Map<BinaryString, BinaryString> map = new HashMap<>();
        map.put(BinaryString.fromString("a"), BinaryString.fromString("b"));
        map.put(BinaryString.fromString("c"), BinaryString.fromString("d"));
        GenericArray array = new GenericArray(new Object[] {new GenericMap(map)});
        genericRow.setField(0, array);
        arrowFormatWriter.write(genericRow);
        arrowFormatWriter.flush();

        VectorSchemaRoot vsr = arrowFormatWriter.getVectorSchemaRoot();
        ListVector listVector = (ListVector) vsr.getVector(0);
        MapVector mapVector = (MapVector) listVector.getDataVector();
        assertThat(mapVector.getValueCount()).isEqualTo(1);
        VarCharVector keyVector =
                (VarCharVector) mapVector.getDataVector().getChildrenFromFields().get(0);
        assertThat(keyVector.getValueCount()).isEqualTo(2);
        assertThat(new String(keyVector.get(0))).isEqualTo("a");
        assertThat(new String(keyVector.get(1))).isEqualTo("c");
        VarCharVector valueVector =
                (VarCharVector) mapVector.getDataVector().getChildrenFromFields().get(1);
        assertThat(valueVector.getValueCount()).isEqualTo(2);
        assertThat(new String(valueVector.get(0))).isEqualTo("b");
        assertThat(new String(valueVector.get(1))).isEqualTo("d");
        arrowFormatWriter.reset();
    }

    @Test
    public void testWriteMapArrayTwice() {
        try (ArrowFormatWriter arrowFormatWriter =
                new ArrowFormatWriter(
                        RowType.of(
                                DataTypes.MAP(DataTypes.INT(), DataTypes.ARRAY(DataTypes.INT()))),
                        1,
                        true)) {
            writeAndCheckMapArray(arrowFormatWriter);
            writeAndCheckMapArray(arrowFormatWriter);
        }
    }

    private void writeAndCheckMapArray(ArrowFormatWriter arrowFormatWriter) {
        GenericRow genericRow = new GenericRow(1);
        GenericArray array1 = new GenericArray(new Object[] {1, 2});
        GenericArray array2 = new GenericArray(new Object[] {3, 4});
        Map<Integer, GenericArray> map = new HashMap<>();
        map.put(1, array1);
        map.put(2, array2);
        GenericMap genericMap = new GenericMap(map);
        genericRow.setField(0, genericMap);
        arrowFormatWriter.write(genericRow);
        arrowFormatWriter.flush();

        VectorSchemaRoot vsr = arrowFormatWriter.getVectorSchemaRoot();
        MapVector mapVector = (MapVector) vsr.getVector(0);
        IntVector keyVector = (IntVector) mapVector.getDataVector().getChildrenFromFields().get(0);
        assertThat(keyVector.getValueCount()).isEqualTo(2);
        assertThat(keyVector.get(0)).isEqualTo(1);
        assertThat(keyVector.get(1)).isEqualTo(2);
        ListVector valueVector =
                (ListVector) mapVector.getDataVector().getChildrenFromFields().get(1);
        assertThat(valueVector.getValueCount()).isEqualTo(2);
        IntVector innerValueVector = (IntVector) valueVector.getDataVector();
        assertThat(innerValueVector.getValueCount()).isEqualTo(4);
        assertThat(innerValueVector.get(0)).isEqualTo(1);
        assertThat(innerValueVector.get(1)).isEqualTo(2);
        assertThat(innerValueVector.get(2)).isEqualTo(3);
        assertThat(innerValueVector.get(3)).isEqualTo(4);
        arrowFormatWriter.reset();
    }

    @Test
    public void testWriteRowArrayTwice() {
        try (ArrowFormatWriter arrowFormatWriter =
                new ArrowFormatWriter(
                        RowType.of(DataTypes.ROW(DataTypes.ARRAY(DataTypes.INT()))), 1, true)) {
            writeAndCheckRowArray(arrowFormatWriter);
            writeAndCheckRowArray(arrowFormatWriter);
        }
    }

    private void writeAndCheckRowArray(ArrowFormatWriter arrowFormatWriter) {
        GenericRow genericRow = new GenericRow(1);
        GenericRow innerRow = new GenericRow(1);
        GenericArray array = new GenericArray(new Object[] {1, 2});
        innerRow.setField(0, array);
        genericRow.setField(0, innerRow);
        arrowFormatWriter.write(genericRow);
        arrowFormatWriter.flush();

        VectorSchemaRoot vsr = arrowFormatWriter.getVectorSchemaRoot();
        assertThat(vsr.getRowCount()).isEqualTo(1);
        StructVector structVector = (StructVector) vsr.getVector(0);
        ListVector listVector = (ListVector) structVector.getChildrenFromFields().get(0);
        assertThat(listVector.getValueCount()).isEqualTo(1);
        IntVector dataVector = (IntVector) listVector.getDataVector();
        assertThat(dataVector.getValueCount()).isEqualTo(2);
        assertThat(dataVector.get(0)).isEqualTo(1);
        assertThat(dataVector.get(1)).isEqualTo(2);
        arrowFormatWriter.reset();
    }

    private void writeAndCheck(ArrowFormatCWriter writer) {
        List<InternalRow> list = new ArrayList<>();
        List<InternalRow.FieldGetter> fieldGetters = new ArrayList<>();

        for (int i = 0; i < PRIMITIVE_TYPE.getFieldCount(); i++) {
            fieldGetters.add(InternalRow.createFieldGetter(PRIMITIVE_TYPE.getTypeAt(i), i));
        }
        for (int i = 0; i < 1000; i++) {
            list.add(GenericRow.of(randomRowValues(null)));
        }

        list.forEach(writer::write);

        writer.flush();
        VectorSchemaRoot vectorSchemaRoot = writer.getVectorSchemaRoot();

        ArrowBatchReader arrowBatchReader = new ArrowBatchReader(PRIMITIVE_TYPE, true);
        Iterable<InternalRow> rows = arrowBatchReader.readBatch(vectorSchemaRoot);

        Iterator<InternalRow> iterator = rows.iterator();
        for (int i = 0; i < 1000; i++) {
            InternalRow actual = iterator.next();
            InternalRow expectec = list.get(i);

            for (InternalRow.FieldGetter fieldGetter : fieldGetters) {
                assertThat(fieldGetter.getFieldOrNull(actual))
                        .isEqualTo(fieldGetter.getFieldOrNull(expectec));
            }
        }
        vectorSchemaRoot.close();
    }

    private void writeAndCheckCustom(
            ArrowFormatCWriter writer,
            Arrow2PaimonVectorConverter.Arrow2PaimonVectorConvertorVisitor visitor) {
        List<InternalRow> list = new ArrayList<>();
        List<InternalRow.FieldGetter> fieldGetters = new ArrayList<>();

        for (int i = 0; i < PRIMITIVE_TYPE.getFieldCount(); i++) {
            fieldGetters.add(InternalRow.createFieldGetter(PRIMITIVE_TYPE.getTypeAt(i), i));
        }
        for (int i = 0; i < 1000; i++) {
            list.add(GenericRow.of(randomRowValues(null)));
        }

        list.forEach(writer::write);

        writer.flush();
        VectorSchemaRoot vectorSchemaRoot = writer.getVectorSchemaRoot();

        ArrowBatchReader arrowBatchReader = new ArrowBatchReader(PRIMITIVE_TYPE, true, visitor);
        Iterable<InternalRow> rows = arrowBatchReader.readBatch(vectorSchemaRoot);

        Iterator<InternalRow> iterator = rows.iterator();
        for (int i = 0; i < 1000; i++) {
            InternalRow actual = iterator.next();
            InternalRow expectec = list.get(i);

            for (InternalRow.FieldGetter fieldGetter : fieldGetters) {
                assertThat(fieldGetter.getFieldOrNull(actual))
                        .isEqualTo(fieldGetter.getFieldOrNull(expectec));
            }
        }
        vectorSchemaRoot.close();
    }

    private Object[] randomRowValues(boolean[] nullable) {
        Object[] values = new Object[18];
        values[0] = BinaryString.fromString(StringUtils.getRandomString(RND, 10, 10));
        values[1] = BinaryString.fromString(StringUtils.getRandomString(RND, 1, 20));
        values[2] = RND.nextBoolean();
        values[3] = randomBytes(10, 10);
        values[4] = randomBytes(1, 20);
        values[5] = Decimal.fromBigDecimal(new BigDecimal("0.22"), 2, 2);
        values[6] = Decimal.fromBigDecimal(new BigDecimal("12312455.22"), 38, 2);
        values[7] = Decimal.fromBigDecimal(new BigDecimal("12455.1"), 10, 1);
        values[8] = (byte) RND.nextInt(Byte.MAX_VALUE);
        values[9] = (short) RND.nextInt(Short.MAX_VALUE);
        values[10] = RND.nextInt();
        values[11] = RND.nextLong();
        values[12] = RND.nextFloat();
        values[13] = RND.nextDouble();
        values[14] = RND.nextInt();
        values[15] = Timestamp.fromEpochMillis(RND.nextInt(1000));
        values[16] = Timestamp.fromEpochMillis(RND.nextInt(1000), RND.nextInt(1000) * 1000);
        values[17] = Timestamp.fromEpochMillis(RND.nextInt(1000), RND.nextInt(1000_000));

        for (int i = 0; i < 18; i++) {
            if (nullable != null && nullable[i] && RND.nextBoolean()) {
                values[i] = null;
            }
        }

        return values;
    }

    private byte[] randomBytes(int minLength, int maxLength) {
        int len = RND.nextInt(maxLength - minLength + 1) + minLength;
        byte[] bytes = new byte[len];
        for (int i = 0; i < len; i++) {
            bytes[i] = (byte) RND.nextInt(10);
        }
        return bytes;
    }

    @Test
    public void testTimestampArrowFieldTypeTimezone() {
        for (int precision : new int[] {0, 3, 6, 9}) {
            // TIMESTAMP_LTZ should use UTC
            FieldType ltzFieldType =
                    DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(precision)
                            .accept(ArrowFieldTypeConversion.ARROW_FIELD_TYPE_VISITOR);
            ArrowType.Timestamp ltzType = (ArrowType.Timestamp) ltzFieldType.getType();
            assertThat(ltzType.getTimezone()).isEqualTo("UTC");

            // TIMESTAMP should have no timezone
            FieldType tsFieldType =
                    DataTypes.TIMESTAMP(precision)
                            .accept(ArrowFieldTypeConversion.ARROW_FIELD_TYPE_VISITOR);
            ArrowType.Timestamp tsType = (ArrowType.Timestamp) tsFieldType.getType();
            assertThat(tsType.getTimezone()).isNull();
        }
    }

    private static class CloseCountingRootAllocator extends RootAllocator {

        private int closeCount;

        @Override
        public void close() {
            closeCount++;
            super.close();
        }

        int closeCount() {
            return closeCount;
        }
    }
}
