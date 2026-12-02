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
import org.apache.paimon.utils.Range;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import static org.apache.paimon.utils.Preconditions.checkArgument;

/** Snapshot and table schema used to build a global index for a Data Evolution table. */
public final class DataEvolutionIndexSourceMeta {

    public static final long UNKNOWN_SCHEMA_ID = -1L;

    // "DEIX". The marker distinguishes this metadata from primary-key index source metadata.
    private static final int MAGIC = 0x44454958;
    private static final int LEGACY_VERSION = 1;
    private static final int VERSION = 2;
    private static final int COVERAGE_VERSION = 3;
    private static final int HEADER_SIZE = 2 * Integer.BYTES + 2 * Long.BYTES;

    private final long scanSnapshotId;
    private final long sourceSchemaId;
    @Nullable private final List<Range> relativeCoverage;

    public DataEvolutionIndexSourceMeta(long scanSnapshotId) {
        this(scanSnapshotId, UNKNOWN_SCHEMA_ID);
    }

    public DataEvolutionIndexSourceMeta(long scanSnapshotId, long sourceSchemaId) {
        this(scanSnapshotId, sourceSchemaId, null);
    }

    /** A spatial group stores its coverage once. Its other files carry an empty list. */
    public DataEvolutionIndexSourceMeta(
            long scanSnapshotId, long sourceSchemaId, @Nullable List<Range> relativeCoverage) {
        checkArgument(scanSnapshotId > 0, "Scan snapshot id must be positive.");
        checkArgument(
                sourceSchemaId >= UNKNOWN_SCHEMA_ID,
                "Source schema id must be -1 or non-negative.");
        this.scanSnapshotId = scanSnapshotId;
        this.sourceSchemaId = sourceSchemaId;
        this.relativeCoverage = relativeCoverage;
    }

    public long scanSnapshotId() {
        return scanSnapshotId;
    }

    public long sourceSchemaId() {
        return sourceSchemaId;
    }

    public byte[] serialize() {
        try {
            DataOutputSerializer output = new DataOutputSerializer(HEADER_SIZE);
            output.writeInt(MAGIC);
            output.writeInt(relativeCoverage == null ? VERSION : COVERAGE_VERSION);
            output.writeLong(scanSnapshotId);
            output.writeLong(sourceSchemaId);
            if (relativeCoverage != null) {
                output.writeInt(relativeCoverage.size());
                for (Range range : relativeCoverage) {
                    output.writeLong(range.from);
                    output.writeLong(range.to);
                }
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
                    version == LEGACY_VERSION || version == VERSION || version == COVERAGE_VERSION,
                    "Unsupported data-evolution index source version: %s.",
                    version);
            long scanSnapshotId = input.readLong();
            long sourceSchemaId = version == LEGACY_VERSION ? UNKNOWN_SCHEMA_ID : input.readLong();
            List<Range> relativeCoverage = null;
            if (version == COVERAGE_VERSION) {
                int size = input.readInt();
                checkArgument(
                        size >= 0 && (long) size * 2 * Long.BYTES == input.available(),
                        "Invalid index row ID coverage size: %s.",
                        size);
                relativeCoverage = new ArrayList<>(size);
                for (int i = 0; i < size; i++) {
                    relativeCoverage.add(new Range(input.readLong(), input.readLong()));
                }
            }
            checkArgument(
                    input.available() == 0,
                    "Unexpected trailing bytes in data-evolution index source metadata.");
            return new DataEvolutionIndexSourceMeta(
                    scanSnapshotId, sourceSchemaId, relativeCoverage);
        } catch (IOException e) {
            throw new IllegalArgumentException(
                    "Failed to deserialize data-evolution index source metadata.", e);
        }
    }

    @Nullable
    static List<Range> relativeCoverage(@Nullable byte[] bytes) {
        if (bytes == null || bytes.length <= HEADER_SIZE || !isDataEvolutionMeta(bytes)) {
            return null;
        }
        return deserialize(bytes).relativeCoverage;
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
