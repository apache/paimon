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

package org.apache.paimon.index;

import org.apache.paimon.io.DataInputDeserializer;
import org.apache.paimon.io.DataOutputSerializer;
import org.apache.paimon.utils.JsonSerdeUtil;

import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.core.type.TypeReference;

import javax.annotation.Nullable;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.Map;
import java.util.TreeMap;

import static org.apache.paimon.utils.Preconditions.checkArgument;

/** Source snapshot, schema, and optional extra field indexes for a Data Evolution index. */
public final class DataEvolutionIndexSourceMeta {

    public static final long UNKNOWN_SCHEMA_ID = -1L;

    // "DEIX". The marker distinguishes this metadata from primary-key index source metadata.
    private static final int MAGIC = 0x44454958;
    private static final int LEGACY_VERSION = 1;
    private static final int VERSION = 2;

    private final long scanSnapshotId;
    private final long sourceSchemaId;
    private final Map<Integer, String> extraFieldIndexTypes;

    public DataEvolutionIndexSourceMeta(long scanSnapshotId) {
        this(scanSnapshotId, UNKNOWN_SCHEMA_ID);
    }

    public DataEvolutionIndexSourceMeta(long scanSnapshotId, long sourceSchemaId) {
        this(scanSnapshotId, sourceSchemaId, Collections.emptyMap());
    }

    public DataEvolutionIndexSourceMeta(
            long scanSnapshotId, long sourceSchemaId, Map<Integer, String> extraFieldIndexTypes) {
        checkArgument(scanSnapshotId > 0, "Scan snapshot id must be positive.");
        checkArgument(
                sourceSchemaId >= UNKNOWN_SCHEMA_ID,
                "Source schema id must be -1 or non-negative.");
        checkArgument(
                extraFieldIndexTypes.entrySet().stream()
                        .allMatch(
                                entry ->
                                        entry.getKey() != null
                                                && entry.getKey() >= 0
                                                && entry.getValue() != null
                                                && !entry.getValue().isEmpty()),
                "Invalid extra field index types.");
        this.scanSnapshotId = scanSnapshotId;
        this.sourceSchemaId = sourceSchemaId;
        this.extraFieldIndexTypes =
                extraFieldIndexTypes.isEmpty()
                        ? Collections.emptyMap()
                        : Collections.unmodifiableMap(new TreeMap<>(extraFieldIndexTypes));
    }

    public long scanSnapshotId() {
        return scanSnapshotId;
    }

    public long sourceSchemaId() {
        return sourceSchemaId;
    }

    /** Explicit index types of extra fields in the source range's index definition. */
    public Map<Integer, String> extraFieldIndexTypes() {
        return extraFieldIndexTypes;
    }

    public byte[] serialize() {
        try {
            DataOutputSerializer output =
                    new DataOutputSerializer(2 * Integer.BYTES + 2 * Long.BYTES);
            output.writeInt(MAGIC);
            output.writeInt(VERSION);
            output.writeLong(scanSnapshotId);
            output.writeLong(sourceSchemaId);
            if (!extraFieldIndexTypes.isEmpty()) {
                byte[] types =
                        JsonSerdeUtil.toFlatJson(extraFieldIndexTypes)
                                .getBytes(StandardCharsets.UTF_8);
                output.writeInt(types.length);
                output.write(types);
            }
            return output.getCopyOfBuffer();
        } catch (IOException e) {
            throw new RuntimeException(
                    "Failed to serialize data-evolution index source metadata.", e);
        }
    }

    public static boolean isDataEvolutionMeta(@Nullable byte[] bytes) {
        if (bytes == null || bytes.length < Integer.BYTES) {
            return false;
        }
        try {
            return new DataInputDeserializer(bytes).readInt() == MAGIC;
        } catch (IOException e) {
            return false;
        }
    }

    public static DataEvolutionIndexSourceMeta deserialize(byte[] bytes) {
        try {
            DataInputDeserializer input = new DataInputDeserializer(bytes);
            int magic = input.readInt();
            checkArgument(magic == MAGIC, "Not data-evolution index source metadata.");
            int version = input.readInt();
            checkArgument(
                    version == LEGACY_VERSION || version == VERSION,
                    "Unsupported data-evolution index source version: %s.",
                    version);
            long scanSnapshotId = input.readLong();
            long sourceSchemaId = version == VERSION ? input.readLong() : UNKNOWN_SCHEMA_ID;
            if (input.available() == 0) {
                return new DataEvolutionIndexSourceMeta(scanSnapshotId, sourceSchemaId);
            }
            checkArgument(
                    version == VERSION && input.available() > Integer.BYTES,
                    "Unexpected trailing bytes in data-evolution index source metadata.");
            int length = input.readInt();
            checkArgument(
                    length == input.available(), "Invalid extra field index type metadata length.");
            byte[] types = new byte[length];
            input.readFully(types);
            Map<Integer, String> extraFieldIndexTypes =
                    JsonSerdeUtil.fromJson(
                            new String(types, StandardCharsets.UTF_8),
                            new TypeReference<Map<Integer, String>>() {});
            return new DataEvolutionIndexSourceMeta(
                    scanSnapshotId, sourceSchemaId, extraFieldIndexTypes);
        } catch (IOException e) {
            throw new IllegalArgumentException(
                    "Failed to deserialize data-evolution index source metadata.", e);
        }
    }

    public static DataEvolutionIndexSourceMeta fromIndexFile(IndexFileMeta indexFile) {
        GlobalIndexMeta globalIndexMeta = indexFile.globalIndexMeta();
        checkArgument(
                globalIndexMeta != null && isDataEvolutionMeta(globalIndexMeta.sourceMeta()),
                "Index file %s has no data-evolution source metadata.",
                indexFile.fileName());
        return deserialize(globalIndexMeta.sourceMeta());
    }
}
