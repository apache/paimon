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

package org.apache.paimon.mergetree.lookup;

import org.apache.paimon.KeyValue;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.memory.MemorySegment;
import org.apache.paimon.types.RowKind;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.JsonSerdeUtil;

import javax.annotation.Nullable;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.UUID;
import java.util.function.Function;
import java.util.stream.Collectors;

/** A {@link PersistProcessor} to return {@link PositionedKeyValue}. */
public class PersistValueAndPosProcessor implements PersistProcessor<PositionedKeyValue> {

    private final Function<InternalRow, byte[]> serializer;
    private final Function<byte[], InternalRow> deserializer;

    public PersistValueAndPosProcessor(
            Function<InternalRow, byte[]> serializer, Function<byte[], InternalRow> deserializer) {
        this.serializer = serializer;
        this.deserializer = deserializer;
    }

    @Override
    public boolean withPosition() {
        return true;
    }

    @Override
    public byte[] persistToDisk(KeyValue kv) {
        throw new UnsupportedOperationException();
    }

    @Override
    public byte[] persistToDisk(KeyValue kv, long rowPosition) {
        byte[] vBytes = serializer.apply(kv.value());
        byte[] bytes = new byte[vBytes.length + 8 + 8 + 1];
        MemorySegment segment = MemorySegment.wrap(bytes);
        segment.put(0, vBytes);
        segment.putLong(bytes.length - 17, rowPosition);
        segment.putLong(bytes.length - 9, kv.sequenceNumber());
        segment.put(bytes.length - 1, kv.valueKind().toByteValue());
        return bytes;
    }

    @Override
    public PositionedKeyValue readFromDisk(
            InternalRow key, int level, byte[] bytes, String fileName) {
        InternalRow value = deserializer.apply(bytes);
        MemorySegment segment = MemorySegment.wrap(bytes);
        long rowPosition = segment.getLong(bytes.length - 17);
        long sequenceNumber = segment.getLong(bytes.length - 9);
        RowKind rowKind = RowKind.fromByteValue(bytes[bytes.length - 1]);
        return new PositionedKeyValue(
                new KeyValue().replace(key, sequenceNumber, rowKind, value).setLevel(level),
                fileName,
                rowPosition);
    }

    public static Factory<PositionedKeyValue> factory(RowType valueType) {
        return factory(valueType, "position-and-value");
    }

    public static Factory<PositionedKeyValue> sequenceFactory(RowType sequenceType) {
        String layout =
                JsonSerdeUtil.toFlatJson(
                        sequenceType.getFields().stream()
                                .map(field -> Arrays.asList(field.id(), field.type()))
                                .collect(Collectors.toList()));
        UUID layoutId = UUID.nameUUIDFromBytes(layout.getBytes(StandardCharsets.UTF_8));
        return factory(sequenceType, "position-and-sequence-" + layoutId);
    }

    private static Factory<PositionedKeyValue> factory(RowType valueType, String identifier) {
        return new Factory<PositionedKeyValue>() {
            @Override
            public String identifier() {
                return identifier;
            }

            @Override
            public PersistProcessor<PositionedKeyValue> create(
                    String fileSerVersion,
                    LookupSerializerFactory serializerFactory,
                    @Nullable RowType fileSchema) {
                return new PersistValueAndPosProcessor(
                        serializerFactory.createSerializer(valueType),
                        serializerFactory.createDeserializer(
                                fileSerVersion, valueType, fileSchema));
            }
        };
    }
}
