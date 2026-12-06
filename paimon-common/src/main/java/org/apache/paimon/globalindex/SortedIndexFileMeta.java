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

package org.apache.paimon.globalindex;

import org.apache.paimon.memory.MemorySlice;
import org.apache.paimon.memory.MemorySliceInput;
import org.apache.paimon.memory.MemorySliceOutput;

import javax.annotation.Nullable;

import static org.apache.paimon.utils.Preconditions.checkArgument;

/** Manifest-level min/max metadata for one global index file. */
public class SortedIndexFileMeta {

    private static final byte FORMAT_VERSION_WITH_NULL_FLAGS = 1;
    private static final byte FIRST_KEY_IS_NULL = 1;
    private static final byte LAST_KEY_IS_NULL = 1 << 1;

    @Nullable private final int[] indexedChildFieldIds;
    @Nullable private final byte[] firstKey;
    @Nullable private final byte[] lastKey;
    private final boolean hasNulls;
    private final boolean ambiguousNullBounds;

    public SortedIndexFileMeta(
            @Nullable byte[] firstKey, @Nullable byte[] lastKey, boolean hasNulls) {
        this(firstKey, lastKey, hasNulls, false);
    }

    private SortedIndexFileMeta(
            @Nullable byte[] firstKey,
            @Nullable byte[] lastKey,
            boolean hasNulls,
            boolean ambiguousNullBounds) {
        this(firstKey, lastKey, hasNulls, ambiguousNullBounds, null);
    }

    public SortedIndexFileMeta(
            byte[] firstKey, byte[] lastKey, boolean hasNulls, int[] indexedChildFieldIds) {
        this(firstKey, lastKey, hasNulls, false, indexedChildFieldIds);
    }

    private SortedIndexFileMeta(
            byte[] firstKey,
            byte[] lastKey,
            boolean hasNulls,
            boolean ambiguousNullBounds,
            int[] indexedChildFieldIds) {
        this.indexedChildFieldIds =
                indexedChildFieldIds == null ? null : indexedChildFieldIds.clone();
        this.ambiguousNullBounds = ambiguousNullBounds;
        this.firstKey = firstKey;
        this.lastKey = lastKey;
        this.hasNulls = hasNulls;
    }

    @Nullable
    public int[] indexedChildFieldIds() {
        return indexedChildFieldIds == null ? null : indexedChildFieldIds.clone();
    }

    @Nullable
    public byte[] firstKey() {
        return firstKey;
    }

    @Nullable
    public byte[] getFirstKey() {
        return firstKey;
    }

    @Nullable
    public byte[] lastKey() {
        return lastKey;
    }

    @Nullable
    public byte[] getLastKey() {
        return lastKey;
    }

    public boolean hasNulls() {
        return hasNulls;
    }

    public boolean onlyNulls() {
        return !ambiguousNullBounds && firstKey() == null && lastKey() == null;
    }

    /** Legacy zero-length bounds cannot distinguish all-null files from empty keys plus nulls. */
    public boolean hasAmbiguousNullBounds() {
        return ambiguousNullBounds;
    }

    private int memorySize() {
        return (firstKey == null ? 0 : firstKey.length)
                + (lastKey == null ? 0 : lastKey.length)
                + (ambiguousNullBounds ? 9 : 11)
                + (indexedChildFieldIds == null ? 0 : 8 + 4 * indexedChildFieldIds.length);
    }

    public byte[] serialize() {
        MemorySliceOutput sliceOutput = new MemorySliceOutput(memorySize());
        byte nullKeyFlags = 0;
        if (firstKey != null) {
            sliceOutput.writeInt(firstKey.length);
            sliceOutput.writeBytes(firstKey);
        } else {
            sliceOutput.writeInt(0);
            nullKeyFlags |= FIRST_KEY_IS_NULL;
        }
        if (lastKey != null) {
            sliceOutput.writeInt(lastKey.length);
            sliceOutput.writeBytes(lastKey);
        } else {
            sliceOutput.writeInt(0);
            nullKeyFlags |= LAST_KEY_IS_NULL;
        }
        sliceOutput.writeByte(hasNulls ? 1 : 0);
        // Preserve unknown legacy bounds when metadata is serialized again.
        if (!ambiguousNullBounds) {
            sliceOutput.writeByte(FORMAT_VERSION_WITH_NULL_FLAGS);
            sliceOutput.writeByte(nullKeyFlags);
        }
        if (indexedChildFieldIds != null) {
            sliceOutput.writeInt(1);
            sliceOutput.writeInt(indexedChildFieldIds.length);
            for (int fieldId : indexedChildFieldIds) {
                sliceOutput.writeInt(fieldId);
            }
        }
        return sliceOutput.toSlice().getHeapMemory();
    }

    public static SortedIndexFileMeta deserialize(byte[] data) {
        MemorySliceInput sliceInput = MemorySlice.wrap(data).toInput();
        int firstKeyLength = sliceInput.readInt();
        byte[] firstKey = readKey(sliceInput, firstKeyLength);
        int lastKeyLength = sliceInput.readInt();
        byte[] lastKey = readKey(sliceInput, lastKeyLength);
        boolean hasNulls = sliceInput.readByte() == 1;

        if (sliceInput.available() >= 2) {
            int formatVersion = sliceInput.readByte();
            if (formatVersion == FORMAT_VERSION_WITH_NULL_FLAGS) {
                int nullKeyFlags = sliceInput.readByte();
                firstKey = (nullKeyFlags & FIRST_KEY_IS_NULL) != 0 ? null : firstKey;
                lastKey = (nullKeyFlags & LAST_KEY_IS_NULL) != 0 ? null : lastKey;
            }
        } else if (firstKeyLength == 0 && lastKeyLength == 0 && hasNulls) {
            // These bytes also represent empty non-null keys together with nulls. Readers must
            // inspect the index file instead of treating this metadata as proof of all-null data.
            return new SortedIndexFileMeta(null, null, true, true);
        }
        int[] children = null;
        if (sliceInput.available() > 0) {
            checkArgument(
                    sliceInput.readInt() == 1, "Unsupported multivalue child metadata version");
            int count = sliceInput.readInt();
            checkArgument(
                    count >= 0 && count <= sliceInput.available() / 4,
                    "Invalid indexed child count");
            children = new int[count];
            for (int i = 0; i < count; i++) {
                children[i] = sliceInput.readInt();
            }
        }
        return new SortedIndexFileMeta(firstKey, lastKey, hasNulls, children);
    }

    private static byte[] readKey(MemorySliceInput sliceInput, int keyLength) {
        return sliceInput.readSlice(keyLength).copyBytes();
    }
}
