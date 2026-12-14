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

package org.apache.paimon.format.avro;

import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.BinaryVector;
import org.apache.paimon.data.Blob;
import org.apache.paimon.data.Decimal;
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericMap;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypeRoot;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.UriReader;

import org.apache.avro.AvroRuntimeException;
import org.apache.avro.Schema;
import org.apache.avro.io.BinaryDecoder;
import org.apache.avro.io.Decoder;
import org.apache.avro.util.Utf8;
import org.jetbrains.annotations.NotNull;

import javax.annotation.Nullable;

import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Factory to create {@link FieldReader}. */
public class FieldReaderFactory implements AvroSchemaVisitor<FieldReader> {

    @Nullable private final UriReader uriReader;

    public FieldReaderFactory() {
        this(null);
    }

    public FieldReaderFactory(@Nullable UriReader uriReader) {
        this.uriReader = uriReader;
    }

    private static final FieldReader STRING_READER = new StringReader();

    private static final FieldReader BYTES_READER = new BytesReader();

    private static final FieldReader BOOLEAN_READER = new BooleanReader();

    private static final FieldReader TINYINT_READER = new TinyIntReader();

    private static final FieldReader SMALLINT_READER = new SmallIntReader();

    private static final FieldReader INT_READER = new IntReader();

    private static final FieldReader INT_TO_BIGINT_READER = new IntToBigIntReader();

    private static final FieldReader INT_TO_DOUBLE_READER = new IntToDoubleReader();

    private static final FieldReader BIGINT_READER = new BigIntReader();

    private static final FieldReader FLOAT_READER = new FloatReader();

    private static final FieldReader FLOAT_TO_DOUBLE_READER = new FloatToDoubleReader();

    private static final FieldReader DOUBLE_READER = new DoubleReader();

    private static final FieldReader TIMESTAMP_MILLS_READER = new TimestampMillsReader();

    private static final FieldReader TIMESTAMP_MICROS_READER = new TimestampMicrosReader();

    @Override
    public FieldReader primitive(Schema primitive, DataType type) {
        if (primitive.getType() == Schema.Type.BYTES
                && type != null
                && type.getTypeRoot() == DataTypeRoot.BLOB) {
            return new BlobBytesReader(uriReader);
        }
        if (type != null && primitive.getLogicalType() == null) {
            if (primitive.getType() == Schema.Type.INT) {
                if (type.getTypeRoot() == DataTypeRoot.BIGINT) {
                    return INT_TO_BIGINT_READER;
                }
                if (type.getTypeRoot() == DataTypeRoot.DOUBLE) {
                    return INT_TO_DOUBLE_READER;
                }
            }
            if (primitive.getType() == Schema.Type.FLOAT
                    && type.getTypeRoot() == DataTypeRoot.DOUBLE) {
                return FLOAT_TO_DOUBLE_READER;
            }
        }
        return AvroSchemaVisitor.super.primitive(primitive, type);
    }

    @Override
    public FieldReader visitUnion(Schema schema, @Nullable DataType type) {
        int nullIndex = nullableUnionNullIndex(schema);
        return new NullableReader(visit(schema.getTypes().get(1 - nullIndex), type), nullIndex);
    }

    static int nullableUnionNullIndex(Schema schema) {
        List<Schema> types = schema.getTypes();
        if (types.size() != 2) {
            throw new IllegalArgumentException(
                    "Only nullable Avro unions are supported: " + schema);
        }

        if (types.get(0).getType() == Schema.Type.NULL) {
            return 0;
        } else if (types.get(1).getType() == Schema.Type.NULL) {
            return 1;
        }

        throw new IllegalArgumentException("Only nullable Avro unions are supported: " + schema);
    }

    @Override
    public FieldReader visitString() {
        return STRING_READER;
    }

    @Override
    public FieldReader visitBytes() {
        return BYTES_READER;
    }

    @Override
    public FieldReader visitInt() {
        return INT_READER;
    }

    @Override
    public FieldReader visitTinyInt() {
        return TINYINT_READER;
    }

    @Override
    public FieldReader visitSmallInt() {
        return SMALLINT_READER;
    }

    @Override
    public FieldReader visitBoolean() {
        return BOOLEAN_READER;
    }

    @Override
    public FieldReader visitBigInt() {
        return BIGINT_READER;
    }

    @Override
    public FieldReader visitFloat() {
        return FLOAT_READER;
    }

    @Override
    public FieldReader visitDouble() {
        return DOUBLE_READER;
    }

    @Override
    public FieldReader visitTimestampMillis(@Nullable Integer precision) {
        return TIMESTAMP_MILLS_READER;
    }

    @Override
    public FieldReader visitTimestampMicros(@Nullable Integer precision) {
        return TIMESTAMP_MICROS_READER;
    }

    @Override
    public FieldReader visitDecimal(@Nullable Integer precision, @Nullable Integer scale) {
        return new DecimalReader(precision, scale);
    }

    @Override
    public FieldReader visitArray(Schema schema, @Nullable DataType elementType) {
        FieldReader elementReader = visit(schema.getElementType(), elementType);
        return new ArrayReader(elementReader);
    }

    @Override
    public FieldReader visitArrayVector(Schema schema, @Nullable DataType elementType) {
        FieldReader elementReader = visit(schema.getElementType(), elementType);
        return new ArrayVectorReader(elementReader, elementType);
    }

    @Override
    public FieldReader visitArrayMap(Schema schema, DataType keyType, DataType valueType) {
        RowReader entryReader =
                new RowReader(
                        schema.getElementType(),
                        RowType.of(
                                        new DataType[] {keyType, valueType},
                                        new String[] {"key", "value"})
                                .getFields());
        return new ArrayMapReader(entryReader, keyType, valueType);
    }

    @Override
    public FieldReader visitMap(Schema schema, @Nullable DataType valueType) {
        FieldReader valueReader = visit(schema.getValueType(), valueType);
        MapReader mapReader = new MapReader(valueReader);

        if (valueType != null) {
            if ((valueType.getTypeRoot() == DataTypeRoot.CHAR
                            || valueType.getTypeRoot() == DataTypeRoot.VARCHAR)
                    && schema.getValueType()
                            .equals(
                                    AvroSchemaConverter.convertToSchema(
                                            valueType, Collections.emptyMap()))) {
                // The byte-backed map expects the same nullability and null-first union layout
                // that Paimon's writer uses. Other valid layouts need the schema-aware reader.
                return new StringMapReader(valueType.isNullable(), mapReader);
            }
        }
        return mapReader;
    }

    @Override
    public FieldReader visitRecord(Schema schema, @NotNull List<DataField> fields) {
        return new RowReader(schema, fields);
    }

    private static class NullableReader implements FieldReader {

        private final FieldReader reader;
        private final int nullIndex;

        public NullableReader(FieldReader reader, int nullIndex) {
            this.reader = reader;
            this.nullIndex = nullIndex;
        }

        @Override
        public Object read(Decoder decoder, Object reuse) throws IOException {
            int index = decoder.readIndex();
            return index == nullIndex ? null : reader.read(decoder, reuse);
        }

        @Override
        public void skip(Decoder decoder) throws IOException {
            int index = decoder.readIndex();
            if (index != nullIndex) {
                reader.skip(decoder);
            }
        }
    }

    private static class StringReader implements FieldReader {

        @Override
        public Object read(Decoder decoder, Object reuse) throws IOException {
            Utf8 utf8 = null;
            if (reuse instanceof BinaryString) {
                utf8 = new Utf8(((BinaryString) reuse).toBytes());
            }

            Utf8 string = decoder.readString(utf8);
            return BinaryString.fromBytes(string.getBytes(), 0, string.getByteLength());
        }

        @Override
        public void skip(Decoder decoder) throws IOException {
            decoder.skipString();
        }
    }

    private static class BytesReader implements FieldReader {

        @Override
        public Object read(Decoder decoder, Object reuse) throws IOException {
            return decoder.readBytes(null).array();
        }

        @Override
        public void skip(Decoder decoder) throws IOException {
            decoder.skipBytes();
        }
    }

    private static class BlobBytesReader implements FieldReader {

        private final UriReader uriReader;

        private BlobBytesReader(UriReader uriReader) {
            if (uriReader == null) {
                throw new IllegalArgumentException(
                        "UriReader must not be null for BlobBytesReader.");
            }
            this.uriReader = uriReader;
        }

        @Override
        public Object read(Decoder decoder, Object reuse) throws IOException {
            byte[] bytes = decoder.readBytes(null).array();
            return Blob.fromBytesWithReader(bytes, uriReader, null, false);
        }

        @Override
        public void skip(Decoder decoder) throws IOException {
            decoder.skipBytes();
        }
    }

    private static class BooleanReader implements FieldReader {

        @Override
        public Object read(Decoder decoder, Object reuse) throws IOException {
            return decoder.readBoolean();
        }

        @Override
        public void skip(Decoder decoder) throws IOException {
            decoder.readBoolean();
        }
    }

    private static class TinyIntReader implements FieldReader {

        @Override
        public Object read(Decoder decoder, Object reuse) throws IOException {
            return (byte) decoder.readInt();
        }

        @Override
        public void skip(Decoder decoder) throws IOException {
            decoder.readInt();
        }
    }

    private static class SmallIntReader implements FieldReader {

        @Override
        public Object read(Decoder decoder, Object reuse) throws IOException {
            return (short) decoder.readInt();
        }

        @Override
        public void skip(Decoder decoder) throws IOException {
            decoder.readInt();
        }
    }

    private static class IntReader implements FieldReader {

        @Override
        public Object read(Decoder decoder, Object reuse) throws IOException {
            return decoder.readInt();
        }

        @Override
        public void skip(Decoder decoder) throws IOException {
            decoder.readInt();
        }
    }

    private static class IntToBigIntReader extends IntReader {

        @Override
        public Object read(Decoder decoder, Object reuse) throws IOException {
            return (long) decoder.readInt();
        }
    }

    private static class IntToDoubleReader extends IntReader {

        @Override
        public Object read(Decoder decoder, Object reuse) throws IOException {
            return (double) decoder.readInt();
        }
    }

    private static class BigIntReader implements FieldReader {

        @Override
        public Object read(Decoder decoder, Object reuse) throws IOException {
            return decoder.readLong();
        }

        @Override
        public void skip(Decoder decoder) throws IOException {
            decoder.readLong();
        }
    }

    private static class FloatReader implements FieldReader {

        @Override
        public Object read(Decoder decoder, Object reuse) throws IOException {
            return decoder.readFloat();
        }

        @Override
        public void skip(Decoder decoder) throws IOException {
            decoder.readFloat();
        }
    }

    private static class FloatToDoubleReader extends FloatReader {

        @Override
        public Object read(Decoder decoder, Object reuse) throws IOException {
            return (double) decoder.readFloat();
        }
    }

    private static class DoubleReader implements FieldReader {

        @Override
        public Object read(Decoder decoder, Object reuse) throws IOException {
            return decoder.readDouble();
        }

        @Override
        public void skip(Decoder decoder) throws IOException {
            decoder.readDouble();
        }
    }

    private static class DecimalReader implements FieldReader {

        private final Integer precision;
        private final Integer scale;

        private DecimalReader(Integer precision, Integer scale) {
            this.precision = precision;
            this.scale = scale;
        }

        @Override
        public Object read(Decoder decoder, Object reuse) throws IOException {
            if (precision == null || scale == null) {
                throw new AvroRuntimeException(
                        "Can't reader record when precision or scale is null.");
            }
            byte[] bytes = (byte[]) BYTES_READER.read(decoder, null);
            return Decimal.fromBigDecimal(
                    new BigDecimal(new BigInteger(bytes), scale), precision, scale);
        }

        @Override
        public void skip(Decoder decoder) throws IOException {
            BYTES_READER.skip(decoder);
        }
    }

    private static class TimestampMillsReader implements FieldReader {

        @Override
        public Object read(Decoder decoder, Object reuse) throws IOException {
            return Timestamp.fromEpochMillis(decoder.readLong());
        }

        @Override
        public void skip(Decoder decoder) throws IOException {
            decoder.readLong();
        }
    }

    private static class TimestampMicrosReader implements FieldReader {

        @Override
        public Object read(Decoder decoder, Object reuse) throws IOException {
            return Timestamp.fromMicros(decoder.readLong());
        }

        @Override
        public void skip(Decoder decoder) throws IOException {
            decoder.readLong();
        }
    }

    private static class ArrayReader implements FieldReader {

        private final FieldReader elementReader;
        private final List<Object> reusedList = new ArrayList<>();

        private ArrayReader(FieldReader elementReader) {
            this.elementReader = elementReader;
        }

        @Override
        public Object read(Decoder decoder, Object reuse) throws IOException {
            reusedList.clear();
            long chunkLength = decoder.readArrayStart();

            while (chunkLength > 0) {
                for (int i = 0; i < chunkLength; i += 1) {
                    reusedList.add(elementReader.read(decoder, null));
                }

                chunkLength = decoder.arrayNext();
            }

            return new GenericArray(reusedList.toArray());
        }

        @Override
        public void skip(Decoder decoder) throws IOException {
            long chunkLength = decoder.readArrayStart();

            while (chunkLength > 0) {
                for (int i = 0; i < chunkLength; i += 1) {
                    elementReader.skip(decoder);
                }

                chunkLength = decoder.arrayNext();
            }
        }
    }

    private static class ArrayVectorReader extends ArrayReader {

        private final DataType elementType;

        private ArrayVectorReader(FieldReader elementReader, DataType elementType) {
            super(elementReader);
            this.elementType = elementType;
        }

        @Override
        public Object read(Decoder decoder, Object reuse) throws IOException {
            GenericArray array = (GenericArray) super.read(decoder, reuse);
            return BinaryVector.fromInternalArray(array, elementType);
        }
    }

    private static class ArrayMapReader implements FieldReader {

        private final RowReader entryReader;
        private final InternalRow.FieldGetter keyGetter;
        private final InternalRow.FieldGetter valueGetter;

        private final List<Object> reusedKeyList = new ArrayList<>();
        private final List<Object> reusedValueList = new ArrayList<>();

        private ArrayMapReader(RowReader entryReader, DataType keyType, DataType valueType) {
            this.entryReader = entryReader;
            this.keyGetter = InternalRow.createFieldGetter(keyType, 0);
            this.valueGetter = InternalRow.createFieldGetter(valueType, 1);
        }

        @Override
        public Object read(Decoder decoder, Object reuse) throws IOException {
            reusedKeyList.clear();
            reusedValueList.clear();
            long chunkLength = decoder.readArrayStart();

            while (chunkLength > 0) {
                for (int i = 0; i < chunkLength; i += 1) {
                    InternalRow entry = entryReader.read(decoder, null);
                    reusedKeyList.add(keyGetter.getFieldOrNull(entry));
                    reusedValueList.add(valueGetter.getFieldOrNull(entry));
                }
                chunkLength = decoder.arrayNext();
            }

            Map<Object, Object> map = new LinkedHashMap<>();
            Object[] keys = reusedKeyList.toArray();
            Object[] values = reusedValueList.toArray();
            for (int i = 0; i < keys.length; i++) {
                map.put(keys[i], values[i]);
            }
            return new GenericMap(map);
        }

        @Override
        public void skip(Decoder decoder) throws IOException {
            long chunkLength = decoder.readMapStart();
            while (chunkLength > 0) {
                for (int i = 0; i < chunkLength; i += 1) {
                    entryReader.skip(decoder);
                }
                chunkLength = decoder.mapNext();
            }
        }
    }

    private static class MapReader implements FieldReader {

        private final FieldReader valueReader;
        private final List<Object> reusedKeyList = new ArrayList<>();
        private final List<Object> reusedValueList = new ArrayList<>();

        private MapReader(FieldReader valueReader) {
            this.valueReader = valueReader;
        }

        @Override
        public Object read(Decoder decoder, Object reuse) throws IOException {
            reusedKeyList.clear();
            reusedValueList.clear();

            long chunkLength = decoder.readMapStart();
            while (chunkLength > 0) {
                for (int i = 0; i < chunkLength; i += 1) {
                    reusedKeyList.add(STRING_READER.read(decoder, null));
                    reusedValueList.add(valueReader.read(decoder, null));
                }
                chunkLength = decoder.mapNext();
            }

            Map<Object, Object> map = new LinkedHashMap<>();
            Object[] keys = reusedKeyList.toArray();
            Object[] values = reusedValueList.toArray();
            for (int i = 0; i < keys.length; i++) {
                map.put(keys[i], values[i]);
            }

            return new GenericMap(map);
        }

        @Override
        public void skip(Decoder decoder) throws IOException {
            long chunkLength = decoder.readMapStart();
            while (chunkLength > 0) {
                for (int i = 0; i < chunkLength; i += 1) {
                    STRING_READER.skip(decoder);
                    valueReader.skip(decoder);
                }
                chunkLength = decoder.mapNext();
            }
        }
    }

    private static class StringMapReader implements FieldReader {

        private final boolean valueNullable;
        private final MapReader fallbackReader;

        public StringMapReader(boolean valueNullable, MapReader fallbackReader) {
            this.valueNullable = valueNullable;
            this.fallbackReader = fallbackReader;
        }

        @Override
        public Object read(Decoder decoder, Object reuse) throws IOException {
            if (decoder instanceof BinaryDecoder) {
                return AvroBytesStringMap.create((BinaryDecoder) decoder, valueNullable);
            } else {
                return fallbackReader.read(decoder, reuse);
            }
        }

        @Override
        public void skip(Decoder decoder) throws IOException {
            long chunkLength = decoder.readMapStart();
            while (chunkLength > 0) {
                for (int i = 0; i < chunkLength; i += 1) {
                    STRING_READER.skip(decoder);
                    STRING_READER.skip(decoder);
                }
                chunkLength = decoder.mapNext();
            }
        }
    }

    public RowReader createRowReader(Schema schema, List<DataField> fields) {
        return new RowReader(schema, fields);
    }

    /** A {@link FieldReader} to read {@link InternalRow}. */
    public class RowReader implements FieldReader {

        private final FieldReader[] fieldReaders;
        private final int[] mapping;
        private final int[] mappingBack;

        public RowReader(Schema schema, List<DataField> fields) {
            List<Schema.Field> schemaFields = schema.getFields();
            this.mapping = new int[fields.size()];
            this.mappingBack = new int[schemaFields.size()];
            Arrays.fill(mappingBack, -1);
            for (int i = 0; i < mapping.length; i++) {
                DataField field = fields.get(i);
                Schema.Field schemaField = schema.getField(field.name());
                if (schemaField != null) {
                    int index = schemaFields.indexOf(schemaField);
                    this.mapping[i] = index;
                    this.mappingBack[index] = i;
                } else {
                    this.mapping[i] = -1;
                }
            }

            this.fieldReaders = new FieldReader[schemaFields.size()];
            for (int i = 0, fieldsSize = schemaFields.size(); i < fieldsSize; i++) {
                Schema.Field field = schemaFields.get(i);
                if (mappingBack[i] >= 0) {
                    DataType type = fields.get(mappingBack[i]).type();
                    fieldReaders[i] = visit(field.schema(), type);
                } else {
                    fieldReaders[i] = visit(field.schema(), null);
                }
            }
        }

        @Override
        public InternalRow read(Decoder decoder, Object reuse) throws IOException {
            GenericRow row;
            if (reuse instanceof GenericRow
                    && ((GenericRow) reuse).getFieldCount() == mapping.length) {
                row = (GenericRow) reuse;
            } else {
                row = new GenericRow(mapping.length);
            }

            for (int i = 0; i < fieldReaders.length; i += 1) {
                int outputPosition = mappingBack[i];
                if (outputPosition >= 0) {
                    row.setField(
                            outputPosition,
                            fieldReaders[i].read(decoder, row.getField(outputPosition)));
                } else {
                    fieldReaders[i].skip(decoder);
                }
            }

            for (int i = 0; i < mapping.length; i++) {
                if (mapping[i] < 0) {
                    row.setField(i, null);
                }
            }

            return row;
        }

        @Override
        public void skip(Decoder decoder) throws IOException {
            for (FieldReader fieldReader : fieldReaders) {
                fieldReader.skip(decoder);
            }
        }
    }
}
