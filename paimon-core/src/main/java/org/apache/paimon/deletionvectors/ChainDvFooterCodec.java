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
import org.apache.paimon.deletionvectors.ChainDvDependencyFingerprint.PartitionDependency;
import org.apache.paimon.utils.SerializationUtils;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Chain DV footer encoding: partition dictionary, front-coded directory with per-entry full-delete
 * flags, and dependencies.
 */
final class ChainDvFooterCodec {
    private static final int MAX_ENTRIES = 256 * 1024;
    private static final int MAX_DEPENDENCIES = 64 * 1024;
    private static final int MAX_PARTITION_BYTES = 16 * 1024 * 1024;
    private static final int MAX_NAME_BYTES = 32 * 1024 * 1024;

    private ChainDvFooterCodec() {}

    // Check front coding and partition dictionary expansion before allocating keys, rows,
    // strings or lookup maps. Run the same check on output so every written footer is readable.
    private static void checkBudget(byte[] bytes) throws IOException {
        ChainDeletionVectorsIndexFile.checkFooterSize(bytes.length);
        DataInputStream in = new DataInputStream(new ByteArrayInputStream(bytes));
        int[] partitions = new int[readCount(in, MAX_ENTRIES)];
        long partitionBytes = 0;
        for (int i = 0; i < partitions.length; i++) {
            partitions[i] = skipBytes(in);
            partitionBytes += partitions[i];
        }
        int entries = readCount(in, MAX_ENTRIES);
        long names = 0;
        long previous = 0;
        for (int i = 0; i < entries; i++) {
            in.readInt();
            int partition = in.readInt();
            if (partition < 0 || partition >= partitions.length) {
                throw new IOException("Invalid partition dictionary index");
            }
            partitionBytes += partitions[partition];
            int prefix = in.readInt();
            if (prefix < 0 || prefix > previous) {
                throw new IOException("Invalid file name prefix");
            }
            previous = (long) prefix + skipBytes(in);
            names += previous;
            if (names > MAX_NAME_BYTES || partitionBytes > MAX_PARTITION_BYTES) {
                throw new IOException("Chain DV expanded directory exceeds budget");
            }
            in.readLong();
            in.readInt();
            in.readLong();
            in.readBoolean();
        }
        if (in.readBoolean()) {
            partitionBytes += skipBytes(in);
        }
        in.readLong();
        in.readLong();
        int dependencies = readCount(in, MAX_DEPENDENCIES);
        for (int i = 0; i < dependencies; i++) {
            partitionBytes += skipBytes(in);
            in.readLong();
            in.readInt();
            skipBytes(in);
        }
        if (partitionBytes > MAX_PARTITION_BYTES) {
            throw new IOException("Chain DV partition bytes exceed budget");
        }
    }

    private static int skipBytes(DataInputStream in) throws IOException {
        int length = in.readInt();
        if (length < 0 || in.skipBytes(length) != length) {
            throw new IOException("Invalid chain DV footer length");
        }
        return length;
    }

    static byte[] encode(ChainDvFooter footer) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytes);
        Map<BinaryRow, Integer> partitions = new LinkedHashMap<>();
        for (ChainDvDirectoryEntry entry : footer.entries()) {
            BinaryRow partition = entry.key().sourcePartition();
            if (!partitions.containsKey(partition)) {
                partitions.put(partition, partitions.size());
            }
        }
        out.writeInt(partitions.size());
        for (BinaryRow partition : partitions.keySet()) {
            writeRow(out, partition);
        }
        out.writeInt(footer.entries().size());
        byte[] previous = new byte[0];
        for (ChainDvDirectoryEntry entry : footer.entries()) {
            out.writeInt(entry.key().bucket());
            out.writeInt(partitions.get(entry.key().sourcePartition()));
            byte[] name = entry.key().fileName().getBytes(StandardCharsets.UTF_8);
            int prefix = 0;
            while (prefix < Math.min(previous.length, name.length)
                    && previous[prefix] == name[prefix]) {
                prefix++;
            }
            out.writeInt(prefix);
            writeBytes(out, Arrays.copyOfRange(name, prefix, name.length));
            out.writeLong(entry.offset());
            out.writeInt(entry.length());
            out.writeLong(entry.cardinality());
            out.writeBoolean(entry.fullyDeleted());
            previous = name;
        }
        ChainDvDependencyFingerprint fingerprint = footer.dependencyFingerprint();
        out.writeBoolean(fingerprint.basePartition() != null);
        if (fingerprint.basePartition() != null) {
            writeRow(out, fingerprint.basePartition());
        }
        out.writeLong(fingerprint.baseSnapshotId());
        out.writeLong(fingerprint.deltaSnapshotId());
        out.writeInt(fingerprint.dependencies().size());
        for (PartitionDependency dependency : fingerprint.dependencies()) {
            writeRow(out, dependency.partition());
            out.writeLong(dependency.snapshotId());
            out.writeInt(dependency.fileCount());
            writeBytes(out, dependency.activeFilesDigest().getBytes(StandardCharsets.UTF_8));
        }
        ChainDeletionVectorsIndexFile.checkFooterSize(bytes.size());
        byte[] encoded = bytes.toByteArray();
        checkBudget(encoded);
        return encoded;
    }

    static ChainDvFooter decode(byte[] bytes, byte version, byte serializer, byte compression)
            throws IOException {
        DataInputStream in = new DataInputStream(new ByteArrayInputStream(bytes));
        checkBudget(bytes);
        int count = readCount(in, MAX_ENTRIES);
        List<BinaryRow> partitions = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            partitions.add(readRow(in));
        }
        count = readCount(in, MAX_ENTRIES);
        List<ChainDvDirectoryEntry> entries = new ArrayList<>();
        byte[] previous = new byte[0];
        for (int i = 0; i < count; i++) {
            int bucket = in.readInt();
            int partition = in.readInt();
            if (partition < 0 || partition >= partitions.size()) {
                throw new IOException("Invalid partition dictionary index");
            }
            int prefix = in.readInt();
            if (prefix < 0 || prefix > previous.length) {
                throw new IOException("Invalid file name prefix");
            }
            byte[] suffix = readBytes(in);
            if ((long) prefix + suffix.length > bytes.length) {
                throw new IOException("Invalid file name length");
            }
            byte[] name = Arrays.copyOf(previous, prefix + suffix.length);
            System.arraycopy(suffix, 0, name, prefix, suffix.length);
            ChainDvFileKey key =
                    new ChainDvFileKey(
                            bucket,
                            partitions.get(partition),
                            new String(name, StandardCharsets.UTF_8));
            entries.add(
                    new ChainDvDirectoryEntry(
                            key, in.readLong(), in.readInt(), in.readLong(), in.readBoolean()));
            previous = name;
        }
        BinaryRow base = in.readBoolean() ? readRow(in) : null;
        long baseSnapshot = in.readLong();
        long deltaSnapshot = in.readLong();
        count = readCount(in, MAX_DEPENDENCIES);
        List<PartitionDependency> dependencies = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            dependencies.add(
                    new PartitionDependency(
                            readRow(in),
                            in.readLong(),
                            in.readInt(),
                            new String(readBytes(in), StandardCharsets.UTF_8)));
        }
        if (in.available() != 0) {
            throw new IOException("Trailing bytes in chain DV footer");
        }
        return new ChainDvFooter(
                version,
                serializer,
                compression,
                entries,
                new ChainDvDependencyFingerprint(base, baseSnapshot, deltaSnapshot, dependencies));
    }

    private static int readCount(DataInputStream in, int limit) throws IOException {
        int count = in.readInt();
        if (count < 0 || count > limit || count > in.available() / 4) {
            throw new IOException("Invalid chain DV footer count");
        }
        return count;
    }

    private static void writeBytes(DataOutputStream out, byte[] bytes) throws IOException {
        out.writeInt(bytes.length);
        out.write(bytes);
    }

    private static byte[] readBytes(DataInputStream in) throws IOException {
        int length = in.readInt();
        if (length < 0 || length > in.available()) {
            throw new IOException("Invalid chain DV footer length");
        }
        byte[] bytes = new byte[length];
        in.readFully(bytes);
        return bytes;
    }

    private static void writeRow(DataOutputStream out, BinaryRow row) throws IOException {
        writeBytes(out, SerializationUtils.serializeBinaryRow(row));
    }

    private static BinaryRow readRow(DataInputStream in) throws IOException {
        byte[] bytes = readBytes(in);
        if (bytes.length < 4) {
            throw new IOException("Invalid binary row");
        }
        BinaryRow row = SerializationUtils.deserializeBinaryRow(bytes);
        if (row.getFieldCount() < 0
                || row.getFieldCount() > row.getSizeInBytes() / Long.BYTES
                || row.getFixedLengthPartSize() > row.getSizeInBytes()) {
            throw new IOException("Invalid binary row size");
        }
        return row;
    }
}
