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

package org.apache.paimon.deletionvectors;

import java.util.Objects;

import static org.apache.paimon.utils.Preconditions.checkArgument;

/** Payload record location; length excludes the size and CRC32 integers. */
public final class ChainDvDirectoryEntry {
    private final ChainDvFileKey key;
    private final long offset;
    private final int length;
    private final long cardinality;
    private final boolean fullyDeleted;

    public ChainDvDirectoryEntry(
            ChainDvFileKey key, long offset, int length, long cardinality, boolean fullyDeleted) {
        checkArgument(
                offset >= 3 && length >= 0 && cardinality >= 0, "Invalid chain DV directory entry");
        this.key = Objects.requireNonNull(key);
        this.offset = offset;
        this.length = length;
        this.cardinality = cardinality;
        this.fullyDeleted = fullyDeleted;
    }

    public ChainDvFileKey key() {
        return key;
    }

    public long offset() {
        return offset;
    }

    public int length() {
        return length;
    }

    public long cardinality() {
        return cardinality;
    }

    public boolean fullyDeleted() {
        return fullyDeleted;
    }

    public long endOffset() {
        return offset + length + 8L;
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (!(obj instanceof ChainDvDirectoryEntry)) {
            return false;
        }
        ChainDvDirectoryEntry other = (ChainDvDirectoryEntry) obj;
        return key.equals(other.key)
                && offset == other.offset
                && length == other.length
                && cardinality == other.cardinality
                && fullyDeleted == other.fullyDeleted;
    }

    @Override
    public int hashCode() {
        return Objects.hash(key, offset, length, cardinality, fullyDeleted);
    }
}
