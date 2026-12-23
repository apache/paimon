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

package org.apache.paimon.data;

import org.apache.paimon.catalog.Identifier;

import java.io.Serializable;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Objects;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.apache.paimon.catalog.Identifier.UNKNOWN_DATABASE;

/**
 * Serialized metadata for a BLOB view field.
 *
 * <p>A blob view only stores the coordinates needed to locate the original blob value in the
 * upstream table: {@code identifier}, {@code fieldId} and {@code rowId}. The actual blob data is
 * resolved at read time by scanning the upstream table.
 */
public class BlobViewStruct implements Serializable {

    private static final long serialVersionUID = 1L;

    private static final long MAGIC = 0x424C4F4256494557L; // "BLOBVIEW"
    private static final byte LEGACY_VERSION = 1;
    private static final byte CURRENT_VERSION = 2;

    private final Identifier identifier;
    private final int fieldId;
    private final long rowId;

    public BlobViewStruct(Identifier identifier, int fieldId, long rowId) {
        this.identifier = Objects.requireNonNull(identifier, "identifier");
        this.fieldId = fieldId;
        this.rowId = rowId;
    }

    public Identifier identifier() {
        return identifier;
    }

    public int fieldId() {
        return fieldId;
    }

    public long rowId() {
        return rowId;
    }

    public byte[] serialize() {
        if (UNKNOWN_DATABASE.equals(identifier.getDatabaseName())) {
            throw new IllegalArgumentException(
                    "Blob view upstream table identifier must include database name: "
                            + identifier.getFullName());
        }
        // Keep v1 byte-for-byte for existing databases, including dotted object names.
        // V2 stores the database and object as two length-prefixed UTF-8 strings.
        boolean nested = identifier.getDatabaseName().contains(".");
        byte[] database = nested ? identifier.getDatabaseName().getBytes(UTF_8) : null;
        byte[] name =
                (nested ? identifier.getObjectName() : identifier.getFullName()).getBytes(UTF_8);
        int size = 1 + 8 + 4 + name.length + 4 + 8 + (nested ? 4 + database.length : 0);
        ByteBuffer buffer = ByteBuffer.allocate(size).order(ByteOrder.LITTLE_ENDIAN);
        buffer.put(nested ? CURRENT_VERSION : LEGACY_VERSION);
        buffer.putLong(MAGIC);
        if (nested) {
            buffer.putInt(database.length).put(database);
        }
        buffer.putInt(name.length).put(name);
        buffer.putInt(fieldId);
        buffer.putLong(rowId);
        return buffer.array();
    }

    public static BlobViewStruct deserialize(byte[] bytes) {
        if (bytes == null || bytes.length < Byte.BYTES) {
            throw invalidPayload("too short");
        }

        ByteBuffer buffer = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN);
        byte version = buffer.get();

        if (version != LEGACY_VERSION && version != CURRENT_VERSION) {
            throw new UnsupportedOperationException(
                    "Expecting BlobViewStruct version to be 1 or "
                            + CURRENT_VERSION
                            + ", but found "
                            + version
                            + ".");
        }

        checkRemaining(buffer, Long.BYTES, "too short");
        long magic = buffer.getLong();
        if (magic != MAGIC) {
            throw new IllegalArgumentException(
                    "Invalid BlobViewStruct: missing magic header. Expected magic: "
                            + MAGIC
                            + ", but found: "
                            + magic);
        }

        Identifier identifier =
                version == LEGACY_VERSION
                        ? Identifier.fromString(readString(buffer))
                        : Identifier.create(readString(buffer), readString(buffer));
        checkRemaining(buffer, Integer.BYTES + Long.BYTES, "missing fieldId/rowId");
        return new BlobViewStruct(identifier, buffer.getInt(), buffer.getLong());
    }

    private static String readString(ByteBuffer buffer) {
        checkRemaining(buffer, Integer.BYTES, "too short");
        int length = buffer.getInt();
        if (length < 0) {
            throw invalidPayload("negative identifier length: " + length);
        }
        checkRemaining(buffer, length, "identifier length exceeds data size");
        byte[] bytes = new byte[length];
        buffer.get(bytes);
        return new String(bytes, UTF_8);
    }

    private static void checkRemaining(ByteBuffer buffer, int length, String message) {
        if (buffer.remaining() < length) {
            throw invalidPayload(message);
        }
    }

    private static IllegalArgumentException invalidPayload(String message) {
        return new IllegalArgumentException("Invalid BlobViewStruct data: " + message);
    }

    public static boolean isBlobViewStruct(byte[] bytes) {
        if (bytes == null || bytes.length < 9) {
            return false;
        }
        ByteBuffer buffer = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN);
        byte version = buffer.get();
        return (version == LEGACY_VERSION || version == CURRENT_VERSION)
                && MAGIC == buffer.getLong();
    }

    @Override
    public boolean equals(Object o) {
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        BlobViewStruct that = (BlobViewStruct) o;
        return fieldId == that.fieldId
                && rowId == that.rowId
                && Objects.equals(identifier, that.identifier);
    }

    @Override
    public int hashCode() {
        return Objects.hash(identifier, fieldId, rowId);
    }

    @Override
    public String toString() {
        return "BlobViewStruct{identifier="
                + identifier.getFullName()
                + ", fieldId="
                + fieldId
                + ", rowId="
                + rowId
                + "}";
    }
}
