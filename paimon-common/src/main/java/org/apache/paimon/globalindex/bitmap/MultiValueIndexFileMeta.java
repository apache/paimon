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

package org.apache.paimon.globalindex.bitmap;

import java.nio.ByteBuffer;

import static org.apache.paimon.utils.Preconditions.checkArgument;

/** Per-file child field IDs and serialized sorted bounds for ARRAY&lt;ROW&gt; indexes. */
public final class MultiValueIndexFileMeta {

    private static final int VERSION = 1;

    private final int[] indexedChildFieldIds;
    private final byte[] bounds;

    MultiValueIndexFileMeta(int[] indexedChildFieldIds, byte[] bounds) {
        this.indexedChildFieldIds = indexedChildFieldIds;
        this.bounds = bounds;
    }

    public int[] indexedChildFieldIds() {
        return indexedChildFieldIds.clone();
    }

    byte[] bounds() {
        return bounds;
    }

    byte[] serialize() {
        ByteBuffer buffer =
                ByteBuffer.allocate(
                        (2 + indexedChildFieldIds.length) * Integer.BYTES + bounds.length);
        buffer.putInt(VERSION).putInt(indexedChildFieldIds.length);
        for (int id : indexedChildFieldIds) {
            buffer.putInt(id);
        }
        return buffer.put(bounds).array();
    }

    /** Check coverage without copying sorted bounds during planning. */
    public static boolean containsChild(byte[] data, int fieldId) {
        ByteBuffer buffer = readHeader(data);
        int count = readFieldCount(buffer);
        for (int i = 0; i < count; i++) {
            if (buffer.getInt() == fieldId) {
                return true;
            }
        }
        return false;
    }

    private static ByteBuffer readHeader(byte[] data) {
        checkArgument(
                data != null && data.length >= 2 * Integer.BYTES, "Truncated multivalue metadata");
        ByteBuffer buffer = ByteBuffer.wrap(data);
        checkArgument(buffer.getInt() == VERSION, "Unsupported multivalue metadata version");
        return buffer;
    }

    private static int readFieldCount(ByteBuffer buffer) {
        int count = buffer.getInt();
        checkArgument(
                count > 0 && (long) count * Integer.BYTES < buffer.remaining(),
                "Invalid multivalue field count");
        return count;
    }

    public static MultiValueIndexFileMeta deserialize(byte[] data) {
        ByteBuffer buffer = readHeader(data);
        int count = readFieldCount(buffer);
        int[] ids = new int[count];
        for (int i = 0; i < count; i++) {
            ids[i] = buffer.getInt();
        }
        byte[] bounds = new byte[buffer.remaining()];
        buffer.get(bounds);
        return new MultiValueIndexFileMeta(ids, bounds);
    }
}
