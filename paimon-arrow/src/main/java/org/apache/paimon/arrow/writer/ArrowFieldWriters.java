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

package org.apache.paimon.arrow.writer;

import org.apache.paimon.arrow.ArrowUtils;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.DataGetters;
import org.apache.paimon.data.InternalArray;
import org.apache.paimon.data.InternalMap;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.InternalVector;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.data.columnar.ArrayColumnVector;
import org.apache.paimon.data.columnar.BooleanColumnVector;
import org.apache.paimon.data.columnar.ByteColumnVector;
import org.apache.paimon.data.columnar.BytesColumnVector;
import org.apache.paimon.data.columnar.ColumnVector;
import org.apache.paimon.data.columnar.ColumnarArray;
import org.apache.paimon.data.columnar.ColumnarMap;
import org.apache.paimon.data.columnar.DecimalColumnVector;
import org.apache.paimon.data.columnar.DoubleColumnVector;
import org.apache.paimon.data.columnar.FloatColumnVector;
import org.apache.paimon.data.columnar.IntColumnVector;
import org.apache.paimon.data.columnar.LongColumnVector;
import org.apache.paimon.data.columnar.MapColumnVector;
import org.apache.paimon.data.columnar.RowColumnVector;
import org.apache.paimon.data.columnar.ShortColumnVector;
import org.apache.paimon.data.columnar.TimestampColumnVector;
import org.apache.paimon.data.columnar.VecColumnVector;
import org.apache.paimon.data.columnar.VectorizedColumnBatch;
import org.apache.paimon.data.variant.GenericVariant;
import org.apache.paimon.data.variant.PaimonShreddingUtils;
import org.apache.paimon.data.variant.Variant;
import org.apache.paimon.data.variant.VariantSchema;
import org.apache.paimon.memory.MemorySegment;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.IntArrayList;

import org.apache.arrow.memory.ArrowBuf;
import org.apache.arrow.vector.BaseVariableWidthVector;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.BitVector;
import org.apache.arrow.vector.DateDayVector;
import org.apache.arrow.vector.Decimal256Vector;
import org.apache.arrow.vector.DecimalVector;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.Float4Vector;
import org.apache.arrow.vector.Float8Vector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.SmallIntVector;
import org.apache.arrow.vector.TimeMilliVector;
import org.apache.arrow.vector.TimeStampVector;
import org.apache.arrow.vector.TinyIntVector;
import org.apache.arrow.vector.VarBinaryVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.complex.FixedSizeListVector;
import org.apache.arrow.vector.complex.ListVector;
import org.apache.arrow.vector.complex.MapVector;
import org.apache.arrow.vector.complex.StructVector;

import javax.annotation.Nullable;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.time.ZoneId;
import java.util.Arrays;
import java.util.List;

/** Registry of {@link ArrowFieldWriter}s. */
public class ArrowFieldWriters {

    private static final RowType DEFAULT_VARIANT_ROW_TYPE =
            new RowType(
                    Arrays.asList(
                            new DataField(0, Variant.VALUE, DataTypes.BYTES().notNull()),
                            new DataField(1, Variant.METADATA, DataTypes.BYTES().notNull())));

    /** Writer for CHAR & VARCHAR. */
    public static class StringWriter extends ArrowFieldWriter {

        public StringWriter(FieldVector fieldVector, boolean isNullable) {
            super(fieldVector, isNullable);
        }

        @Override
        protected void doWrite(
                ColumnVector columnVector,
                @Nullable int[] pickedInColumn,
                int startIndex,
                int batchRows) {
            VarCharVector varCharVector = (VarCharVector) fieldVector;
            for (int i = 0; i < batchRows; i++) {
                int row = getRowNumber(startIndex, i, pickedInColumn);
                if (columnVector.isNullAt(row)) {
                    varCharVector.setNull(i);
                } else {
                    BytesColumnVector.Bytes value =
                            ((BytesColumnVector) columnVector).getBytes(row);
                    varCharVector.setSafe(i, value.data, value.offset, value.len);
                }
            }
        }

        @Override
        protected void doWrite(int rowIndex, DataGetters getters, int pos) {
            BinaryString binaryString = getters.getString(pos);
            MemorySegment[] segments = binaryString.getSegments();

            // Very important performance optimization, which can avoid copying out new byte array
            if (segments.length == 1) {
                byte[] heapMemory = segments[0].getHeapMemory();
                if (heapMemory != null) {
                    setBytes(
                            (VarCharVector) fieldVector,
                            rowIndex,
                            heapMemory,
                            binaryString.getOffset(),
                            binaryString.getSizeInBytes());
                    return;
                }
            }

            // Else copy new byte array
            ((VarCharVector) fieldVector).setSafe(rowIndex, binaryString.toBytes());
        }
    }

    /**
     * Writes a value at {@code index}. When the value is the next one in sequence and fits in the
     * current buffers, this skips the capacity loops and hole filling of {@code setSafe}, which
     * cost more than the copy for short values.
     */
    private static void setBytes(
            BaseVariableWidthVector vector, int index, byte[] value, int start, int length) {
        int lastSet = vector.getLastSet();
        if (index == lastSet + 1) {
            ArrowBuf offsets = vector.getOffsetBuffer();
            long nextOffsetPosition = (long) (index + 1) * BaseVariableWidthVector.OFFSET_WIDTH;
            if (nextOffsetPosition + BaseVariableWidthVector.OFFSET_WIDTH <= offsets.capacity()
                    && (index >> 3) < vector.getValidityBuffer().capacity()) {
                long startOffset =
                        offsets.getInt((long) index * BaseVariableWidthVector.OFFSET_WIDTH);
                if (startOffset + length <= vector.getDataBuffer().capacity()) {
                    vector.set(index, value, start, length);
                    return;
                }
            }
        }
        vector.setSafe(index, value, start, length);
    }

    /** Writer for BOOLEAN. */
    public static class BooleanWriter extends ArrowFieldWriter {

        public BooleanWriter(FieldVector fieldVector, boolean isNullable) {
            super(fieldVector, isNullable);
        }

        @Override
        protected void doWrite(
                ColumnVector columnVector,
                @Nullable int[] pickedInColumn,
                int startIndex,
                int batchRows) {
            BitVector bitVector = (BitVector) fieldVector;
            for (int i = 0; i < batchRows; i++) {
                int row = getRowNumber(startIndex, i, pickedInColumn);
                if (columnVector.isNullAt(row)) {
                    bitVector.setNull(i);
                } else {
                    int value = ((BooleanColumnVector) columnVector).getBoolean(row) ? 1 : 0;
                    bitVector.setSafe(i, value);
                }
            }
        }

        @Override
        protected void doWrite(int rowIndex, DataGetters getters, int pos) {
            ((BitVector) fieldVector).setSafe(rowIndex, getters.getBoolean(pos) ? 1 : 0);
        }
    }

    /** Writer for BINARY & VARBINARY. */
    public static class BinaryWriter extends ArrowFieldWriter {

        public BinaryWriter(FieldVector fieldVector, boolean isNullable) {
            super(fieldVector, isNullable);
        }

        @Override
        protected void doWrite(
                ColumnVector columnVector,
                @Nullable int[] pickedInColumn,
                int startIndex,
                int batchRows) {
            VarBinaryVector varBinaryVector = (VarBinaryVector) fieldVector;
            for (int i = 0; i < batchRows; i++) {
                int row = getRowNumber(startIndex, i, pickedInColumn);
                if (columnVector.isNullAt(row)) {
                    varBinaryVector.setNull(i);
                } else {
                    byte[] value = ((BytesColumnVector) columnVector).getBytes(row).getBytes();
                    varBinaryVector.setSafe(i, value);
                }
            }
        }

        @Override
        protected void doWrite(int rowIndex, DataGetters getters, int pos) {
            byte[] value = getters.getBinary(pos);
            setBytes((VarBinaryVector) fieldVector, rowIndex, value, 0, value.length);
        }
    }

    /** Writer for DECIMAL. */
    public static class DecimalWriter extends ArrowFieldWriter {

        private final int precision;
        private final int scale;

        public DecimalWriter(
                FieldVector fieldVector, int precision, int scale, boolean isNullable) {
            super(fieldVector, isNullable);
            this.precision = precision;
            this.scale = scale;
        }

        @Override
        protected void doWrite(
                ColumnVector columnVector,
                @Nullable int[] pickedInColumn,
                int startIndex,
                int batchRows) {
            for (int i = 0; i < batchRows; i++) {
                int row = getRowNumber(startIndex, i, pickedInColumn);
                if (columnVector.isNullAt(row)) {
                    fieldVector.setNull(i);
                } else {
                    BigDecimal value =
                            ((DecimalColumnVector) columnVector)
                                    .getDecimal(row, precision, scale)
                                    .toBigDecimal();
                    setDecimal(i, value);
                }
            }
        }

        @Override
        protected void doWrite(int rowIndex, DataGetters getters, int pos) {
            setDecimal(rowIndex, getters.getDecimal(pos, precision, scale).toBigDecimal());
        }

        private void setDecimal(int index, BigDecimal value) {
            if (fieldVector instanceof Decimal256Vector) {
                ((Decimal256Vector) fieldVector).setSafe(index, value);
            } else {
                ((DecimalVector) fieldVector).setSafe(index, value);
            }
        }
    }

    /** Writer for TINYINT. */
    public static class TinyIntWriter extends ArrowFieldWriter {

        public TinyIntWriter(FieldVector fieldVector, boolean isNullable) {
            super(fieldVector, isNullable);
        }

        @Override
        protected void doWrite(
                ColumnVector columnVector,
                @Nullable int[] pickedInColumn,
                int startIndex,
                int batchRows) {
            TinyIntVector tinyIntVector = (TinyIntVector) fieldVector;
            for (int i = 0; i < batchRows; i++) {
                int row = getRowNumber(startIndex, i, pickedInColumn);
                if (columnVector.isNullAt(row)) {
                    tinyIntVector.setNull(i);
                } else {
                    byte value = ((ByteColumnVector) columnVector).getByte(row);
                    tinyIntVector.setSafe(i, value);
                }
            }
        }

        @Override
        protected void doWrite(int rowIndex, DataGetters getters, int pos) {
            ((TinyIntVector) fieldVector).setSafe(rowIndex, getters.getByte(pos));
        }
    }

    /** Writer for SMALLINT. */
    public static class SmallIntWriter extends ArrowFieldWriter {

        public SmallIntWriter(FieldVector fieldVector, boolean isNullable) {
            super(fieldVector, isNullable);
        }

        @Override
        protected void doWrite(
                ColumnVector columnVector,
                @Nullable int[] pickedInColumn,
                int startIndex,
                int batchRows) {
            SmallIntVector smallIntVector = (SmallIntVector) fieldVector;
            for (int i = 0; i < batchRows; i++) {
                int row = getRowNumber(startIndex, i, pickedInColumn);
                if (columnVector.isNullAt(row)) {
                    smallIntVector.setNull(i);
                } else {
                    short value = ((ShortColumnVector) columnVector).getShort(row);
                    smallIntVector.setSafe(i, value);
                }
            }
        }

        @Override
        protected void doWrite(int rowIndex, DataGetters getters, int pos) {
            ((SmallIntVector) fieldVector).setSafe(rowIndex, getters.getShort(pos));
        }
    }

    /** Writer for INT. */
    public static class IntWriter extends ArrowFieldWriter {

        public IntWriter(FieldVector fieldVector, boolean isNullable) {
            super(fieldVector, isNullable);
        }

        @Override
        protected void doWrite(
                ColumnVector columnVector,
                @Nullable int[] pickedInColumn,
                int startIndex,
                int batchRows) {
            IntVector intVector = (IntVector) fieldVector;
            for (int i = 0; i < batchRows; i++) {
                int row = getRowNumber(startIndex, i, pickedInColumn);
                if (columnVector.isNullAt(row)) {
                    intVector.setNull(i);
                } else {
                    int value = ((IntColumnVector) columnVector).getInt(row);
                    intVector.setSafe(i, value);
                }
            }
        }

        @Override
        protected void doWrite(int rowIndex, DataGetters getters, int pos) {
            ((IntVector) fieldVector).setSafe(rowIndex, getters.getInt(pos));
        }
    }

    /** Writer for BIGINT. */
    public static class BigIntWriter extends ArrowFieldWriter {

        public BigIntWriter(FieldVector fieldVector, boolean isNullable) {
            super(fieldVector, isNullable);
        }

        @Override
        protected void doWrite(
                ColumnVector columnVector, int[] pickedInColumn, int startIndex, int batchRows) {
            BigIntVector bigIntVector = (BigIntVector) fieldVector;
            for (int i = 0; i < batchRows; i++) {
                int row = getRowNumber(startIndex, i, pickedInColumn);
                if (columnVector.isNullAt(row)) {
                    bigIntVector.setNull(i);
                } else {
                    long value = ((LongColumnVector) columnVector).getLong(row);
                    bigIntVector.setSafe(i, value);
                }
            }
        }

        @Override
        protected void doWrite(int rowIndex, DataGetters getters, int pos) {
            ((BigIntVector) fieldVector).setSafe(rowIndex, getters.getLong(pos));
        }
    }

    /** Writer for FLOAT. */
    public static class FloatWriter extends ArrowFieldWriter {

        public FloatWriter(FieldVector fieldVector, boolean isNullable) {
            super(fieldVector, isNullable);
        }

        @Override
        protected void doWrite(
                ColumnVector columnVector,
                @Nullable int[] pickedInColumn,
                int startIndex,
                int batchRows) {
            Float4Vector float4Vector = (Float4Vector) fieldVector;
            for (int i = 0; i < batchRows; i++) {
                int row = getRowNumber(startIndex, i, pickedInColumn);
                if (columnVector.isNullAt(row)) {
                    float4Vector.setNull(i);
                } else {
                    float value = ((FloatColumnVector) columnVector).getFloat(row);
                    float4Vector.setSafe(i, value);
                }
            }
        }

        @Override
        protected void doWrite(int rowIndex, DataGetters getters, int pos) {
            ((Float4Vector) fieldVector).setSafe(rowIndex, getters.getFloat(pos));
        }
    }

    /** Writer for DOUBLE. */
    public static class DoubleWriter extends ArrowFieldWriter {

        public DoubleWriter(FieldVector fieldVector, boolean isNullable) {
            super(fieldVector, isNullable);
        }

        @Override
        protected void doWrite(
                ColumnVector columnVector,
                @Nullable int[] pickedInColumn,
                int startIndex,
                int batchRows) {
            Float8Vector float8Vector = (Float8Vector) fieldVector;
            for (int i = 0; i < batchRows; i++) {
                int row = getRowNumber(startIndex, i, pickedInColumn);
                if (columnVector.isNullAt(row)) {
                    float8Vector.setNull(i);
                } else {
                    double value = ((DoubleColumnVector) columnVector).getDouble(row);
                    float8Vector.setSafe(i, value);
                }
            }
        }

        @Override
        protected void doWrite(int rowIndex, DataGetters getters, int pos) {
            ((Float8Vector) fieldVector).setSafe(rowIndex, getters.getDouble(pos));
        }
    }

    /** Writer for DATE. */
    public static class DateWriter extends ArrowFieldWriter {

        public DateWriter(FieldVector fieldVector, boolean isNullable) {
            super(fieldVector, isNullable);
        }

        @Override
        protected void doWrite(
                ColumnVector columnVector,
                @Nullable int[] pickedInColumn,
                int startIndex,
                int batchRows) {
            DateDayVector dateDayVector = (DateDayVector) fieldVector;
            for (int i = 0; i < batchRows; i++) {
                int row = getRowNumber(startIndex, i, pickedInColumn);
                if (columnVector.isNullAt(row)) {
                    dateDayVector.setNull(i);
                } else {
                    int value = ((IntColumnVector) columnVector).getInt(row);
                    dateDayVector.setSafe(i, value);
                }
            }
        }

        @Override
        protected void doWrite(int rowIndex, DataGetters getters, int pos) {
            ((DateDayVector) fieldVector).setSafe(rowIndex, getters.getInt(pos));
        }
    }

    /** Writer for TIME. */
    public static class TimeWriter extends ArrowFieldWriter {

        public TimeWriter(FieldVector fieldVector, boolean isNullable) {
            super(fieldVector, isNullable);
        }

        @Override
        protected void doWrite(
                ColumnVector columnVector,
                @Nullable int[] pickedInColumn,
                int startIndex,
                int batchRows) {
            TimeMilliVector timeMilliVector = (TimeMilliVector) fieldVector;
            for (int i = 0; i < batchRows; i++) {
                int row = getRowNumber(startIndex, i, pickedInColumn);
                if (columnVector.isNullAt(row)) {
                    timeMilliVector.setNull(i);
                } else {
                    int value = ((IntColumnVector) columnVector).getInt(row);
                    timeMilliVector.setSafe(i, value);
                }
            }
        }

        @Override
        protected void doWrite(int rowIndex, DataGetters getters, int pos) {
            ((TimeMilliVector) fieldVector).setSafe(rowIndex, getters.getInt(pos));
        }
    }

    /** Writer for TIMESTAMP & TIMESTAMP_LTZ. */
    public static class TimestampWriter extends ArrowFieldWriter {

        private final int precision;
        @Nullable private final ZoneId castZoneId;

        public TimestampWriter(
                FieldVector fieldVector,
                int precision,
                @Nullable ZoneId castZoneId,
                boolean isNullable) {
            super(fieldVector, isNullable);
            this.precision = precision;
            this.castZoneId = castZoneId;
        }

        @Override
        protected void doWrite(
                ColumnVector columnVector,
                @Nullable int[] pickedInColumn,
                int startIndex,
                int batchRows) {
            TimeStampVector timeStampVector = (TimeStampVector) fieldVector;
            for (int i = 0; i < batchRows; i++) {
                int row = getRowNumber(startIndex, i, pickedInColumn);
                if (columnVector.isNullAt(row)) {
                    timeStampVector.setNull(i);
                } else {
                    Timestamp timestamp =
                            ((TimestampColumnVector) columnVector).getTimestamp(row, precision);
                    long value = ArrowUtils.timestampToEpoch(timestamp, precision, castZoneId);
                    timeStampVector.setSafe(i, value);
                }
            }
        }

        @Override
        protected void doWrite(int rowIndex, DataGetters getters, int pos) {
            TimeStampVector timeStampNanoVector = (TimeStampVector) fieldVector;
            Timestamp timestamp = getters.getTimestamp(pos, precision);
            long value = ArrowUtils.timestampToEpoch(timestamp, precision, castZoneId);
            timeStampNanoVector.setSafe(rowIndex, value);
        }
    }

    /** Writer for VARIANT. */
    public static class VariantWriter extends ArrowFieldWriter {

        @Nullable private final VariantSchema variantSchema;
        private final ArrowFieldWriter[] fieldWriters;
        private final StructVector structVector;
        private final int fieldCount;
        @Nullable private final VarBinaryVector valueVector;
        @Nullable private final VarBinaryVector metadataVector;

        public VariantWriter(
                FieldVector fieldVector, boolean isNullable, @Nullable RowType shreddingSchema) {
            super(fieldVector, isNullable);
            this.structVector = (StructVector) fieldVector;

            RowType outputRowType;
            if (shreddingSchema != null) {
                this.variantSchema = PaimonShreddingUtils.buildVariantSchema(shreddingSchema);
                outputRowType = shreddingSchema;
            } else {
                this.variantSchema = null;
                outputRowType = DEFAULT_VARIANT_ROW_TYPE;
            }

            this.fieldCount = outputRowType.getFieldCount();
            this.fieldWriters = new ArrowFieldWriter[fieldCount];
            List<FieldVector> children = structVector.getChildrenFromFields();
            if (variantSchema == null) {
                this.valueVector = (VarBinaryVector) children.get(0);
                this.metadataVector = (VarBinaryVector) children.get(1);
            } else {
                this.valueVector = null;
                this.metadataVector = null;
            }
            for (int i = 0; i < fieldCount; i++) {
                fieldWriters[i] =
                        outputRowType
                                .getTypeAt(i)
                                .accept(ArrowFieldWriterFactoryVisitor.INSTANCE)
                                .create(children.get(i), outputRowType.getTypeAt(i).isNullable());
            }
        }

        @Override
        public void reset() {
            super.reset();
            for (ArrowFieldWriter fieldWriter : fieldWriters) {
                fieldWriter.reset();
            }
        }

        @Override
        protected void doWrite(
                ColumnVector columnVector,
                @Nullable int[] pickedInColumn,
                int startIndex,
                int batchRows) {
            RowColumnVector rowColumnVector = (RowColumnVector) columnVector;
            for (int i = 0; i < batchRows; i++) {
                int row = getRowNumber(startIndex, i, pickedInColumn);
                if (columnVector.isNullAt(row)) {
                    structVector.setNull(i);
                    continue;
                }

                InternalRow rowData = rowColumnVector.getRow(row);
                if (variantSchema != null) {
                    // ColumnVector input follows ArrowFormatWriter's logical row type. The
                    // shredding schema describes only the output layout, so the input remains the
                    // logical [value, metadata] Variant row even when both layouts have two fields.
                    Variant variant = Variant.fromRow(rowData);
                    GenericVariant genericVariant =
                            new GenericVariant(variant.valueBuffer(), variant.metadataBuffer());
                    InternalRow shreddedRow =
                            PaimonShreddingUtils.castShredded(genericVariant, variantSchema);
                    writeRow(i, shreddedRow);
                } else {
                    writeVariant(i, Variant.fromRow(rowData));
                }
            }
        }

        @Override
        protected void doWrite(int rowIndex, DataGetters getters, int pos) {
            Variant variant = getters.getVariant(pos);
            if (variantSchema != null) {
                GenericVariant genericVariant =
                        variant instanceof GenericVariant
                                ? (GenericVariant) variant
                                : new GenericVariant(
                                        variant.valueBuffer(), variant.metadataBuffer());
                InternalRow shreddedRow =
                        PaimonShreddingUtils.castShredded(genericVariant, variantSchema);
                writeRow(rowIndex, shreddedRow);
            } else {
                writeVariant(rowIndex, variant);
            }
        }

        private void writeVariant(int rowIndex, Variant variant) {
            if (valueVector == null || metadataVector == null) {
                throw new IllegalStateException("Variant binary vectors are not initialized.");
            }
            writeBuffer(valueVector, rowIndex, variant.valueBuffer());
            writeBuffer(metadataVector, rowIndex, variant.metadataBuffer());
            structVector.setIndexDefined(rowIndex);
        }

        private static void writeBuffer(VarBinaryVector vector, int rowIndex, ByteBuffer buffer) {
            int offset = buffer.position();
            int length = buffer.remaining();
            if (buffer.hasArray()) {
                vector.setSafe(rowIndex, buffer.array(), buffer.arrayOffset() + offset, length);
            } else {
                vector.setSafe(rowIndex, buffer, offset, length);
            }
        }

        private void writeRow(int rowIndex, InternalRow rowData) {
            for (int i = 0; i < fieldCount; i++) {
                fieldWriters[i].write(rowIndex, rowData, i);
            }
            structVector.setIndexDefined(rowIndex);
        }
    }

    /** Writer for ARRAY. */
    public static class ArrayWriter extends ArrowFieldWriter {

        private final ArrowFieldWriter elementWriter;

        private int offset;

        private int[] reusableLengths;

        private int[] reusableOffsets;

        public ArrayWriter(
                FieldVector fieldVector, ArrowFieldWriter elementWriter, boolean isNullable) {
            super(fieldVector, isNullable);
            this.elementWriter = elementWriter;
        }

        @Override
        public void reset() {
            super.reset();
            elementWriter.reset();
            offset = 0;
        }

        @Override
        protected void doWrite(
                ColumnVector columnVector,
                @Nullable int[] pickedInColumn,
                int startIndex,
                int batchRows) {
            ArrayColumnVector arrayColumnVector = (ArrayColumnVector) columnVector;

            int lenSize;
            if (pickedInColumn == null) {
                lenSize = startIndex + batchRows;
            } else {
                // The picked indexes are indexed by output position and may be descending or
                // duplicated (e.g. when generated for the children of a nested collection), so
                // size the buffers by the largest picked index rather than the last one.
                int maxPicked = 0;
                for (int i = startIndex; i < startIndex + batchRows; i++) {
                    maxPicked = Math.max(maxPicked, pickedInColumn[i]);
                }
                lenSize = maxPicked + 1;
            }

            // length and child offset for arrays in [0, startIndex + batchRows)
            if (reusableLengths == null || reusableLengths.length < lenSize) {
                reusableLengths = new int[lenSize];
                reusableOffsets = new int[lenSize];
            }
            int[] lengths = reusableLengths;
            int[] offsets = reusableOffsets;
            // Only use the first lenSize elements, reset if needed
            for (int i = 0; i < lenSize; i++) {
                if (arrayColumnVector.isNullAt(i)) {
                    // null values don't occupy space
                    lengths[i] = 0;
                } else {
                    InternalArray array = arrayColumnVector.getArray(i);
                    lengths[i] = array.size();
                    // the child elements of an array are not necessarily placed right after the
                    // elements of the previous array, some readers (e.g. parquet) insert a
                    // placeholder slot for null / empty arrays
                    offsets[i] =
                            array instanceof ColumnarArray
                                    ? ((ColumnarArray) array).getOffset()
                                    : -1;
                }
            }

            ArrayChildWriteInfo arrayChildWriteInfo =
                    getArrayChildWriteInfo(pickedInColumn, startIndex, batchRows, lengths, offsets);
            if (arrayChildWriteInfo.rowByRow) {
                writeChildrenByRow(arrayColumnVector, pickedInColumn, startIndex, batchRows);
            } else if (arrayChildWriteInfo.batchRows > 0) {
                // Skip the child vector lookup when there is no child element. Some column
                // vectors (e.g. the fixed partition vectors) don't expose their child vector.
                elementWriter.write(
                        arrayColumnVector.getColumnVector(),
                        arrayChildWriteInfo.pickedInColumn,
                        arrayChildWriteInfo.startIndex,
                        arrayChildWriteInfo.batchRows);
            }

            // set ListVector
            ListVector listVector = (ListVector) fieldVector;
            for (int i = 0; i < batchRows; i++) {
                int row = getRowNumber(startIndex, i, pickedInColumn);
                if (arrayColumnVector.isNullAt(row)) {
                    listVector.setNull(i);
                } else {
                    listVector.startNewValue(i);
                    listVector.endValue(i, lengths[row]);
                }
            }
        }

        /**
         * Writes the elements one by one through {@link InternalArray}, which is used when the
         * physical child offsets are unknown. Reading through the array always addresses the child
         * elements correctly.
         */
        private void writeChildrenByRow(
                ArrayColumnVector arrayColumnVector,
                @Nullable int[] pickedInColumn,
                int startIndex,
                int batchRows) {
            int childIndex = 0;
            for (int i = 0; i < batchRows; i++) {
                int row = getRowNumber(startIndex, i, pickedInColumn);
                if (arrayColumnVector.isNullAt(row)) {
                    continue;
                }
                InternalArray array = arrayColumnVector.getArray(row);
                for (int j = 0; j < array.size(); j++) {
                    elementWriter.write(childIndex + j, array, j);
                }
                childIndex += array.size();
            }
        }

        @Override
        protected void doWrite(int rowIndex, DataGetters getters, int pos) {
            InternalArray array = getters.getArray(pos);
            ListVector listVector = (ListVector) fieldVector;
            listVector.startNewValue(rowIndex);
            for (int arrIndex = 0; arrIndex < array.size(); arrIndex++) {
                int fieldIndex = offset + arrIndex;
                elementWriter.write(fieldIndex, array, arrIndex);
            }
            offset += array.size();
            listVector.endValue(rowIndex, array.size());
        }
    }

    /** Writer for VECTOR. */
    public static class VectorWriter extends ArrowFieldWriter {

        private final ArrowFieldWriter elementWriter;

        private final int length;

        public VectorWriter(
                FieldVector fieldVector,
                int length,
                ArrowFieldWriter elementWriter,
                boolean isNullable) {
            super(fieldVector, isNullable);
            this.length = length;
            this.elementWriter = elementWriter;
        }

        @Override
        public void reset() {
            super.reset();
            elementWriter.reset();
        }

        @Override
        protected void doWrite(
                ColumnVector columnVector,
                @Nullable int[] pickedInColumn,
                int startIndex,
                int batchRows) {
            VecColumnVector vecColumnVector = (VecColumnVector) columnVector;

            if (pickedInColumn == null) {
                elementWriter.write(
                        vecColumnVector.getColumnVector(),
                        null,
                        startIndex * length,
                        batchRows * length);
            } else {
                int[] childPickedInColumn = new int[batchRows * length];
                for (int i = 0; i < batchRows; ++i) {
                    int pickedIndexInChild = pickedInColumn[startIndex + i] * length;
                    for (int j = 0; j < length; ++j) {
                        childPickedInColumn[i * length + j] = pickedIndexInChild + j;
                    }
                }
                elementWriter.write(
                        vecColumnVector.getColumnVector(),
                        childPickedInColumn,
                        0,
                        batchRows * length);
            }

            // set FixedSizeListVector
            FixedSizeListVector listVector = (FixedSizeListVector) fieldVector;
            for (int i = 0; i < batchRows; i++) {
                int row = getRowNumber(startIndex, i, pickedInColumn);
                if (vecColumnVector.isNullAt(row)) {
                    listVector.setNull(i);
                } else {
                    listVector.startNewValue(i);
                }
            }
        }

        @Override
        protected void doWrite(int rowIndex, DataGetters getters, int pos) {
            InternalVector vector = getters.getVector(pos);
            if (vector.size() != length) {
                throw new IllegalArgumentException(
                        String.format(
                                "The size of vector %s is not equal to the length %s",
                                vector.size(), length));
            }
            FixedSizeListVector listVector = (FixedSizeListVector) fieldVector;
            listVector.setNotNull(rowIndex);
            final int rowBase = rowIndex * length;
            for (int vectorIndex = 0; vectorIndex < length; ++vectorIndex) {
                elementWriter.write(rowBase + vectorIndex, vector, vectorIndex);
            }
            // Ensure child value count is large enough.
            listVector
                    .getDataVector()
                    .setValueCount(
                            Math.max(listVector.getDataVector().getValueCount(), rowBase + length));
        }
    }

    /** Writer for MAP. */
    public static class MapWriter extends ArrowFieldWriter {

        private final ArrowFieldWriter keyWriter;
        private final ArrowFieldWriter valueWriter;

        private int offset;

        private int[] reusableLengths;

        private int[] reusableOffsets;

        public MapWriter(
                FieldVector fieldVector,
                ArrowFieldWriter keyWriter,
                ArrowFieldWriter valueWriter,
                boolean isNullable) {
            super(fieldVector, isNullable);
            this.keyWriter = keyWriter;
            this.valueWriter = valueWriter;
        }

        @Override
        public void reset() {
            super.reset();
            keyWriter.reset();
            valueWriter.reset();
            offset = 0;
        }

        @Override
        protected void doWrite(
                ColumnVector columnVector,
                @Nullable int[] pickedInColumn,
                int startIndex,
                int batchRows) {
            MapColumnVector mapColumnVector = (MapColumnVector) columnVector;

            int lenSize;
            if (pickedInColumn == null) {
                lenSize = startIndex + batchRows;
            } else {
                // The picked indexes are indexed by output position and may be descending or
                // duplicated (e.g. when generated for the children of a nested collection), so
                // size the buffers by the largest picked index rather than the last one.
                int maxPicked = 0;
                for (int i = startIndex; i < startIndex + batchRows; i++) {
                    maxPicked = Math.max(maxPicked, pickedInColumn[i]);
                }
                lenSize = maxPicked + 1;
            }

            // length and child offset for maps in [0, startIndex + batchRows)
            if (reusableLengths == null || reusableLengths.length < lenSize) {
                reusableLengths = new int[lenSize];
                reusableOffsets = new int[lenSize];
            }
            int[] lengths = reusableLengths;
            int[] offsets = reusableOffsets;
            for (int i = 0; i < lenSize; i++) {
                if (mapColumnVector.isNullAt(i)) {
                    // null values don't occupy space
                    lengths[i] = 0;
                } else {
                    InternalMap map = mapColumnVector.getMap(i);
                    lengths[i] = map.size();
                    // the entries of a map are not necessarily placed right after the entries of
                    // the previous map, some readers (e.g. parquet) insert a placeholder slot for
                    // null / empty maps
                    offsets[i] = map instanceof ColumnarMap ? ((ColumnarMap) map).getOffset() : -1;
                }
            }

            ArrayChildWriteInfo arrayChildWriteInfo =
                    getArrayChildWriteInfo(pickedInColumn, startIndex, batchRows, lengths, offsets);
            if (arrayChildWriteInfo.rowByRow) {
                writeChildrenByRow(mapColumnVector, pickedInColumn, startIndex, batchRows);
            } else if (arrayChildWriteInfo.batchRows > 0) {
                // Skip the child vector lookup when there is no child entry. Some column vectors
                // (e.g. the fixed partition vectors) don't expose their children.
                keyWriter.write(
                        mapColumnVector.getChildren()[0],
                        arrayChildWriteInfo.pickedInColumn,
                        arrayChildWriteInfo.startIndex,
                        arrayChildWriteInfo.batchRows);
                valueWriter.write(
                        mapColumnVector.getChildren()[1],
                        arrayChildWriteInfo.pickedInColumn,
                        arrayChildWriteInfo.startIndex,
                        arrayChildWriteInfo.batchRows);
            }

            // set inner struct and map
            MapVector mapVector = (MapVector) fieldVector;
            StructVector innerStructVector = (StructVector) mapVector.getDataVector();
            for (int i = 0; i < arrayChildWriteInfo.batchRows; i++) {
                innerStructVector.setIndexDefined(i);
            }

            ListVector listVector = (ListVector) fieldVector;
            for (int i = 0; i < batchRows; i++) {
                int row = getRowNumber(startIndex, i, pickedInColumn);
                if (mapColumnVector.isNullAt(row)) {
                    listVector.setNull(i);
                } else {
                    listVector.startNewValue(i);
                    listVector.endValue(i, lengths[row]);
                }
            }
        }

        /**
         * Writes the entries one by one through {@link InternalMap}, which is used when the
         * physical child offsets are unknown. Reading through the map always addresses the child
         * entries correctly.
         */
        private void writeChildrenByRow(
                MapColumnVector mapColumnVector,
                @Nullable int[] pickedInColumn,
                int startIndex,
                int batchRows) {
            int childIndex = 0;
            for (int i = 0; i < batchRows; i++) {
                int row = getRowNumber(startIndex, i, pickedInColumn);
                if (mapColumnVector.isNullAt(row)) {
                    continue;
                }
                InternalMap map = mapColumnVector.getMap(row);
                InternalArray keyArray = map.keyArray();
                InternalArray valueArray = map.valueArray();
                for (int j = 0; j < map.size(); j++) {
                    keyWriter.write(childIndex + j, keyArray, j);
                    valueWriter.write(childIndex + j, valueArray, j);
                }
                childIndex += map.size();
            }
        }

        @Override
        protected void doWrite(int rowIndex, DataGetters getters, int pos) {
            InternalMap map = getters.getMap(pos);
            InternalArray keyArray = map.keyArray();
            InternalArray valueArray = map.valueArray();
            MapVector mapVector = (MapVector) fieldVector;
            StructVector structVector = (StructVector) mapVector.getDataVector();

            mapVector.startNewValue(rowIndex);
            for (int mapIndex = 0; mapIndex < map.size(); mapIndex++) {
                int fieldIndex = offset + mapIndex;
                keyWriter.write(fieldIndex, keyArray, mapIndex);
                valueWriter.write(fieldIndex, valueArray, mapIndex);
                structVector.setIndexDefined(fieldIndex);
            }
            offset += map.size();
            mapVector.endValue(rowIndex, map.size());
        }
    }

    private static class ArrayChildWriteInfo {
        @Nullable final int[] pickedInColumn;
        final int startIndex;
        final int batchRows;
        // whether the child elements must be written one by one because their physical offsets are
        // unknown
        final boolean rowByRow;

        private ArrayChildWriteInfo(@Nullable int[] pickedInColumn, int startIndex, int batchRows) {
            this(pickedInColumn, startIndex, batchRows, false);
        }

        private ArrayChildWriteInfo(
                @Nullable int[] pickedInColumn, int startIndex, int batchRows, boolean rowByRow) {
            this.pickedInColumn = pickedInColumn;
            this.startIndex = startIndex;
            this.batchRows = batchRows;
            this.rowByRow = rowByRow;
        }

        static ArrayChildWriteInfo rowByRow(int batchRows) {
            return new ArrayChildWriteInfo(null, 0, batchRows, true);
        }
    }

    /**
     * Computes how the child column vector should be written.
     *
     * @param parentOffsets the physical offset of each parent's children in the child column
     *     vector, or a negative value if it is unknown
     */
    private static ArrayChildWriteInfo getArrayChildWriteInfo(
            @Nullable int[] pickedInParentColumn,
            int parentStartIndex,
            int parentBatchRows,
            int[] parentLengths,
            int[] parentOffsets) {
        return pickedInParentColumn == null
                ? getArrayChildWriteInfoWithoutDelete(
                        parentStartIndex, parentBatchRows, parentLengths, parentOffsets)
                : getArrayChildWriteInfoWithDelete(
                        pickedInParentColumn,
                        parentStartIndex,
                        parentBatchRows,
                        parentLengths,
                        parentOffsets);
    }

    private static ArrayChildWriteInfo getArrayChildWriteInfoWithoutDelete(
            int parentStartIndex, int parentBatchRows, int[] parentLengths, int[] parentOffsets) {
        int parentEnd = parentStartIndex + parentBatchRows;
        int childBatchRows = 0;
        for (int i = parentStartIndex; i < parentEnd; i++) {
            childBatchRows += parentLengths[i];
        }
        if (childBatchRows == 0) {
            return new ArrayChildWriteInfo(null, 0, 0);
        }

        // The first element index which is to be written, and whether the children of the written
        // parents are placed contiguously in the child column vector. Null / empty parents take a
        // placeholder slot in some readers, so the physical offsets are only reliable when all
        // offsets can be read and are contiguous.
        int firstElementIndex = -1;
        int expectedOffset = -1;
        boolean contiguous = true;
        for (int i = parentStartIndex; i < parentEnd; i++) {
            int length = parentLengths[i];
            if (length == 0) {
                continue;
            }
            int offset = parentOffsets[i];
            if (offset < 0) {
                return ArrayChildWriteInfo.rowByRow(childBatchRows);
            }
            if (firstElementIndex < 0) {
                firstElementIndex = offset;
                expectedOffset = offset;
            } else if (offset != expectedOffset) {
                contiguous = false;
            }
            expectedOffset += length;
        }

        if (contiguous) {
            return new ArrayChildWriteInfo(null, firstElementIndex, childBatchRows);
        }

        // The children are not contiguous, collect the physical indexes to be written in output
        // order. The physical offsets may be descending or duplicated for nested collections.
        int[] childPicked = new int[childBatchRows];
        int childIndex = 0;
        for (int i = parentStartIndex; i < parentEnd; i++) {
            int length = parentLengths[i];
            int offset = parentOffsets[i];
            for (int j = 0; j < length; j++) {
                childPicked[childIndex++] = offset + j;
            }
        }
        return new ArrayChildWriteInfo(childPicked, 0, childBatchRows);
    }

    private static ArrayChildWriteInfo getArrayChildWriteInfoWithDelete(
            int[] pickedInParentColumn,
            int parentStartIndex,
            int parentBatchRows,
            int[] parentLengths,
            int[] parentOffsets) {
        // count the children of the picked parents first. The picked indexes are indexed by output
        // position, so they may be descending or duplicated and must be visited in output order.
        int parentEnd = parentStartIndex + parentBatchRows;
        int childBatchRows = 0;
        boolean offsetsKnown = true;
        for (int i = parentStartIndex; i < parentEnd; i++) {
            int row = pickedInParentColumn[i];
            int length = parentLengths[row];
            if (length > 0 && parentOffsets[row] < 0) {
                offsetsKnown = false;
            }
            childBatchRows += length;
        }
        if (!offsetsKnown) {
            return ArrayChildWriteInfo.rowByRow(childBatchRows);
        }

        // objects to calculate child pickedInColumn, preserving the output order of the parents
        IntArrayList childPicked = new IntArrayList(1024);
        for (int i = parentStartIndex; i < parentEnd; i++) {
            int row = pickedInParentColumn[i];
            int offset = parentOffsets[row];
            for (int pick = 0; pick < parentLengths[row]; pick++) {
                childPicked.add(pick + offset);
            }
        }
        return new ArrayChildWriteInfo(childPicked.toArray(), 0, childPicked.size());
    }

    /** Writer for ROW. */
    public static class RowWriter extends ArrowFieldWriter {

        private final ArrowFieldWriter[] fieldWriters;

        public RowWriter(
                FieldVector fieldVector, ArrowFieldWriter[] fieldWriters, boolean isNullable) {
            super(fieldVector, isNullable);
            this.fieldWriters = fieldWriters;
        }

        @Override
        public void reset() {
            super.reset();
            for (ArrowFieldWriter fieldWriter : fieldWriters) {
                fieldWriter.reset();
            }
        }

        @Override
        protected void doWrite(
                ColumnVector columnVector,
                @Nullable int[] pickedInColumn,
                int startIndex,
                int batchRows) {
            boolean[] isNull = new boolean[batchRows];
            boolean allNull = true;
            for (int i = 0; i < batchRows; i++) {
                int row = getRowNumber(startIndex, i, pickedInColumn);
                if (columnVector.isNullAt(row)) {
                    isNull[i] = true;
                } else {
                    allNull = false;
                }
            }

            RowColumnVector rowColumnVector = (RowColumnVector) columnVector;
            VectorizedColumnBatch batch = rowColumnVector.getBatch();
            int nestedBatchRows = allNull ? 0 : batchRows;
            for (int i = 0; i < fieldWriters.length; i++) {
                fieldWriters[i].write(
                        batch.columns[i], pickedInColumn, startIndex, nestedBatchRows);
            }

            StructVector structVector = (StructVector) fieldVector;
            for (int i = 0; i < batchRows; i++) {
                if (isNull[i]) {
                    structVector.setNull(i);
                } else {
                    structVector.setIndexDefined(i);
                }
            }
        }

        @Override
        protected void doWrite(int rowIndex, DataGetters getters, int pos) {
            int fieldCount = fieldWriters.length;
            InternalRow row = getters.getRow(pos, fieldCount);
            StructVector structVector = (StructVector) fieldVector;
            for (int i = 0; i < fieldWriters.length; i++) {
                fieldWriters[i].write(rowIndex, row, i);
            }
            structVector.setIndexDefined(rowIndex);
        }
    }
}
