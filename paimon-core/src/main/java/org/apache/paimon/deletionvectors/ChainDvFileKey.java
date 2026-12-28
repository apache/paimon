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

import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.utils.SerializationUtils;

import java.util.Objects;

/**
 * Immutable identity of a physical file across chain partitions and buckets.
 *
 * <p>Ordering is bucket ascending, then {@link SerializationUtils#serializeBinaryRow(BinaryRow)
 * serialized sourcePartition} bytes in unsigned lexicographic order, then fileName in UTF-16 order
 * using {@link String#compareTo(String)}.
 */
public final class ChainDvFileKey implements Comparable<ChainDvFileKey> {
    private final int bucket;
    private final BinaryRow sourcePartition;
    private final String fileName;

    public ChainDvFileKey(int bucket, BinaryRow sourcePartition, String fileName) {
        this.bucket = bucket;
        this.sourcePartition = sourcePartition.copy();
        this.fileName = Objects.requireNonNull(fileName);
    }

    public int bucket() {
        return bucket;
    }

    public BinaryRow sourcePartition() {
        return sourcePartition.copy();
    }

    public String fileName() {
        return fileName;
    }

    @Override
    public int compareTo(ChainDvFileKey other) {
        int result = Integer.compare(bucket, other.bucket);
        if (result != 0) {
            return result;
        }
        result = comparePartitions(sourcePartition, other.sourcePartition);
        return result == 0 ? fileName.compareTo(other.fileName) : result;
    }

    // Keys and dependencies own contiguous copies. Compare the serialized arity and body
    // directly rather than allocating two serialized rows for each comparison during sorting.
    static int comparePartitions(BinaryRow left, BinaryRow right) {
        int arity = Integer.compare(left.getFieldCount(), right.getFieldCount());
        return arity != 0
                ? arity
                : left.getSegments()[0].compare(
                        right.getSegments()[0],
                        left.getOffset(),
                        right.getOffset(),
                        left.getSizeInBytes(),
                        right.getSizeInBytes());
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (!(obj instanceof ChainDvFileKey)) {
            return false;
        }
        ChainDvFileKey other = (ChainDvFileKey) obj;
        return bucket == other.bucket
                && sourcePartition.equals(other.sourcePartition)
                && fileName.equals(other.fileName);
    }

    @Override
    public int hashCode() {
        return Objects.hash(bucket, sourcePartition, fileName);
    }

    @Override
    public String toString() {
        return "ChainDvFileKey{" + bucket + ", " + sourcePartition + ", " + fileName + '}';
    }
}
