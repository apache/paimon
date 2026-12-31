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

import org.apache.paimon.CoreOptions;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataOutputSerializer;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.DeletionFile;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.SerializationUtils;
import org.apache.paimon.utils.StringUtils;

import javax.annotation.Nullable;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

import static org.apache.paimon.utils.Preconditions.checkArgument;

/**
 * Complete content dependency state for a chain deletion vector.
 *
 * <p>The validation key for each dependency is {@code (partition, fileCount, activeFilesDigest)}.
 * Snapshot IDs ({@code baseSnapshotId}, {@code deltaSnapshotId} and {@link
 * PartitionDependency#snapshotId()}) are diagnostic metadata only and MUST NOT be used to reject
 * valid deletion vectors. Use {@link #matchesContent(ChainDvDependencyFingerprint)} for validation.
 *
 * <p>The dependencies cover ALL preceding partitions in the chain group, explicitly including
 * zero-file empty partitions with {@code fileCount = 0}, AND the target delta partition {@code D_k}
 * itself. Dependencies are canonically ordered by the unsigned lexicographic bytes returned by
 * {@link SerializationUtils#serializeBinaryRow(BinaryRow)}; duplicate partitions are rejected.
 */
public final class ChainDvDependencyFingerprint {
    @Nullable private final BinaryRow basePartition;
    private final long baseSnapshotId;
    private final long deltaSnapshotId;
    private final List<PartitionDependency> dependencies;

    public ChainDvDependencyFingerprint(
            @Nullable BinaryRow basePartition,
            long baseSnapshotId,
            long deltaSnapshotId,
            List<PartitionDependency> dependencies) {
        this.basePartition = basePartition == null ? null : basePartition.copy();
        this.baseSnapshotId = baseSnapshotId;
        this.deltaSnapshotId = deltaSnapshotId;
        List<PartitionDependency> sorted = new ArrayList<>(dependencies);
        Set<BinaryRow> partitions = new HashSet<>();
        for (PartitionDependency dependency : sorted) {
            checkArgument(partitions.add(dependency.partition), "Duplicate dependency partition");
        }
        sorted.sort(
                (left, right) -> ChainDvFileKey.comparePartitions(left.partition, right.partition));
        this.dependencies = Collections.unmodifiableList(sorted);
    }

    @Nullable
    public BinaryRow basePartition() {
        return basePartition == null ? null : basePartition.copy();
    }

    public long baseSnapshotId() {
        return baseSnapshotId;
    }

    public long deltaSnapshotId() {
        return deltaSnapshotId;
    }

    public List<PartitionDependency> dependencies() {
        return dependencies;
    }

    /** Compares base partition and dependency content, ignoring all diagnostic snapshot IDs. */
    public boolean matchesContent(ChainDvDependencyFingerprint other) {
        if (!Objects.equals(basePartition, other.basePartition)
                || dependencies.size() != other.dependencies.size()) {
            return false;
        }
        for (int i = 0; i < dependencies.size(); i++) {
            if (!dependencies.get(i).matchesContent(other.dependencies.get(i))) {
                return false;
            }
        }
        return true;
    }

    /**
     * Digests the complete set of splits for one source partition, not an individual read split.
     * Split boundaries and order are immaterial. The schema supplies the effective merge options.
     */
    public static String digestSplits(List<DataSplit> splits, TableSchema schema) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            DataOutputSerializer out = new DataOutputSerializer(256);
            // Hash complete tuples before sorting so a native deletion file stays associated
            // with the correct data file, even when names repeat across buckets.
            List<ByteBuffer> sorted = new ArrayList<>();
            for (DataSplit split : splits) {
                List<DeletionFile> deletions = split.deletionFiles().orElse(null);
                if (deletions != null && deletions.size() != split.dataFiles().size()) {
                    throw new IllegalStateException("Misaligned native deletion files");
                }
                for (int i = 0; i < split.dataFiles().size(); i++) {
                    DataFileMeta file = split.dataFiles().get(i);
                    out.clear();
                    out.writeInt(split.bucket());
                    out.writeUTF(file.fileName());
                    out.writeUTF(file.externalPath().orElse(""));
                    out.writeLong(file.fileSize());
                    out.writeLong(file.rowCount());
                    out.writeLong(file.schemaId());
                    out.writeLong(file.minSequenceNumber());
                    out.writeLong(file.maxSequenceNumber());
                    byte[] embedded = file.embeddedIndex();
                    out.writeInt(embedded == null ? -1 : embedded.length);
                    if (embedded != null) {
                        out.write(embedded);
                    }
                    DeletionFile.serialize(out, deletions == null ? null : deletions.get(i));
                    digest.update(out.getSharedBuffer(), 0, out.length());
                    sorted.add(ByteBuffer.wrap(digest.digest()));
                }
            }
            Collections.sort(sorted);
            out.clear();
            CoreOptions options = new CoreOptions(schema.options());
            out.writeBoolean(options.ignoreDelete());
            out.writeBoolean(options.sequenceFieldSortOrderIsAscending());
            out.writeBoolean(options.snapshotSequenceOrdering());
            List<String> sequenceFields = options.sequenceField();
            out.writeInt(sequenceFields.size());
            RowType rowType = schema.logicalRowType();
            for (String name : sequenceFields) {
                DataField field = rowType.getField(name);
                out.writeInt(field.id());
                out.writeUTF(field.name());
                out.writeUTF(field.type().asSQLString());
            }
            digest.update(out.getSharedBuffer(), 0, out.length());
            sorted.forEach(digest::update);
            return StringUtils.byteToHexString(digest.digest());
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is unavailable", e);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) {
            return true;
        }
        if (!(obj instanceof ChainDvDependencyFingerprint)) {
            return false;
        }
        ChainDvDependencyFingerprint other = (ChainDvDependencyFingerprint) obj;
        return Objects.equals(basePartition, other.basePartition)
                && baseSnapshotId == other.baseSnapshotId
                && deltaSnapshotId == other.deltaSnapshotId
                && dependencies.equals(other.dependencies);
    }

    @Override
    public int hashCode() {
        return Objects.hash(basePartition, baseSnapshotId, deltaSnapshotId, dependencies);
    }

    /** A dependency on an entire physical partition, including an empty partition. */
    public static final class PartitionDependency {
        private final BinaryRow partition;
        private final long snapshotId;
        private final int fileCount;
        private final String activeFilesDigest;

        public PartitionDependency(
                BinaryRow partition, long snapshotId, int fileCount, String activeFilesDigest) {
            checkArgument(fileCount >= 0, "Negative dependency file count");
            this.partition = partition.copy();
            this.snapshotId = snapshotId;
            this.fileCount = fileCount;
            this.activeFilesDigest = Objects.requireNonNull(activeFilesDigest);
        }

        public BinaryRow partition() {
            return partition.copy();
        }

        public long snapshotId() {
            return snapshotId;
        }

        public int fileCount() {
            return fileCount;
        }

        public String activeFilesDigest() {
            return activeFilesDigest;
        }

        /** Compares the validation key, ignoring the diagnostic snapshot ID. */
        public boolean matchesContent(PartitionDependency other) {
            return partition.equals(other.partition)
                    && fileCount == other.fileCount
                    && activeFilesDigest.equals(other.activeFilesDigest);
        }

        @Override
        public boolean equals(Object obj) {
            if (this == obj) {
                return true;
            }
            if (!(obj instanceof PartitionDependency)) {
                return false;
            }
            PartitionDependency other = (PartitionDependency) obj;
            return partition.equals(other.partition)
                    && snapshotId == other.snapshotId
                    && fileCount == other.fileCount
                    && activeFilesDigest.equals(other.activeFilesDigest);
        }

        @Override
        public int hashCode() {
            return Objects.hash(partition, snapshotId, fileCount, activeFilesDigest);
        }
    }
}
