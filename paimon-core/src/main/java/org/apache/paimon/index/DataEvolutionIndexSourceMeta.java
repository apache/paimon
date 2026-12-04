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
import org.apache.paimon.utils.Pair;

import javax.annotation.Nullable;

import java.io.IOException;
import java.nio.ByteBuffer;

import static org.apache.paimon.utils.Preconditions.checkArgument;

/** Snapshot and table schema used to build a global index for a Data Evolution table. */
public final class DataEvolutionIndexSourceMeta {

    public static final long UNKNOWN_SCHEMA_ID = -1L;

    // "DEIX". The marker distinguishes this metadata from primary-key index source metadata.
    private static final int MAGIC = 0x44454958;
    private static final int LEGACY_VERSION = 1;
    private static final int VERSION = 2;

    // Only Java commit messages carry this marker. Manifests always store the plain source.
    private static final int STAGED_ROUTER = 0x524f5554;
    private static final int SOURCE_SIZE = 2 * Integer.BYTES + 2 * Long.BYTES;

    @Nullable private final Pair<String, String> buildRouter;
    private final long scanSnapshotId;
    private final long sourceSchemaId;

    public DataEvolutionIndexSourceMeta(long scanSnapshotId) {
        this(scanSnapshotId, UNKNOWN_SCHEMA_ID);
    }

    public DataEvolutionIndexSourceMeta(long scanSnapshotId, long sourceSchemaId) {
        this(scanSnapshotId, sourceSchemaId, null);
    }

    private DataEvolutionIndexSourceMeta(
            long scanSnapshotId, long sourceSchemaId, @Nullable Pair<String, String> buildRouter) {
        this.buildRouter = buildRouter;
        checkArgument(scanSnapshotId > 0, "Scan snapshot id must be positive.");
        checkArgument(
                sourceSchemaId >= UNKNOWN_SCHEMA_ID,
                "Source schema id must be -1 or non-negative.");
        this.scanSnapshotId = scanSnapshotId;
        this.sourceSchemaId = sourceSchemaId;
    }

    public long scanSnapshotId() {
        return scanSnapshotId;
    }

    public long sourceSchemaId() {
        return sourceSchemaId;
    }

    @Nullable
    public Pair<String, String> buildRouter() {
        return buildRouter;
    }

    /** Source metadata stored in the index manifest. */
    public byte[] serialize() {
        return serializeWithRouter(null);
    }

    /** Declares the physical router used to build this batch before its files are staged. */
    public byte[] serializeWithRouter(@Nullable IndexFileMeta router) {
        try {
            DataOutputSerializer output = new DataOutputSerializer(SOURCE_SIZE);
            output.writeInt(MAGIC);
            output.writeInt(VERSION);
            output.writeLong(scanSnapshotId);
            output.writeLong(sourceSchemaId);
            if (router != null) {
                output.writeInt(STAGED_ROUTER);
                output.writeUTF(router.fileName());
                output.writeBoolean(router.externalPath() != null);
                if (router.externalPath() != null) {
                    output.writeUTF(router.externalPath());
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
                    version == LEGACY_VERSION || version == VERSION,
                    "Unsupported data-evolution index source version: %s.",
                    version);
            long scanSnapshotId = input.readLong();
            long sourceSchemaId = version == VERSION ? input.readLong() : UNKNOWN_SCHEMA_ID;
            Pair<String, String> router = null;
            if (version == VERSION && input.available() >= Integer.BYTES) {
                checkArgument(
                        input.readInt() == STAGED_ROUTER,
                        "Unexpected trailing bytes in data-evolution index source metadata.");
                router = Pair.of(input.readUTF(), input.readBoolean() ? input.readUTF() : null);
            }
            checkArgument(
                    input.available() == 0,
                    "Unexpected trailing bytes in data-evolution index source metadata.");
            return new DataEvolutionIndexSourceMeta(scanSnapshotId, sourceSchemaId, router);
        } catch (IOException e) {
            throw new IllegalArgumentException(
                    "Failed to deserialize data-evolution index source metadata.", e);
        }
    }

    /** Removes the commit-only router declaration before the index file enters a manifest. */
    public static IndexFileMeta forManifest(IndexFileMeta file) {
        GlobalIndexMeta meta = file.globalIndexMeta();
        byte[] source = meta == null ? null : meta.sourceMeta();
        if (source == null
                || source.length < SOURCE_SIZE + Integer.BYTES
                || !isDataEvolutionMeta(source)
                || ByteBuffer.wrap(source).getInt(SOURCE_SIZE) != STAGED_ROUTER) {
            return file;
        }
        return new IndexFileMeta(
                file.indexType(),
                file.fileName(),
                file.fileSize(),
                file.rowCount(),
                file.dvRanges(),
                file.externalPath(),
                new GlobalIndexMeta(
                        meta.rowRangeStart(),
                        meta.rowRangeEnd(),
                        meta.indexFieldId(),
                        meta.extraFieldIds(),
                        meta.indexMeta(),
                        deserialize(source).serialize()));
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
