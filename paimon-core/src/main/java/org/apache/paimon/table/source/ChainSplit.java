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

package org.apache.paimon.table.source;

import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.fs.Path;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataFileMetaSerializer;
import org.apache.paimon.io.DataFileMetaWriteColsLegacySerializer;
import org.apache.paimon.io.DataInputView;
import org.apache.paimon.io.DataInputViewStreamWrapper;
import org.apache.paimon.io.DataOutputView;
import org.apache.paimon.io.DataOutputViewStreamWrapper;
import org.apache.paimon.utils.ObjectSerializer;
import org.apache.paimon.utils.SerializationUtils;

import javax.annotation.Nullable;

import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;

import static org.apache.paimon.utils.FileStorePathFactory.BUCKET_PATH_PREFIX;
import static org.apache.paimon.utils.Preconditions.checkState;

/**
 * A split describes chain table read scope. It follows DataSplit's custom serialization pattern and
 * extends it with branch + partition per data file.
 */
public class ChainSplit implements Split {

    private static final long serialVersionUID = 1L;

    private static final int VERSION_1 = 1;
    private static final int VERSION_4 = 4;
    private static final int VERSION = VERSION_4;

    private BinaryRow logicalPartition;
    private List<DataFileMeta> dataFiles;
    private Map<String, String> fileBranchMapping;
    private Map<String, String> fileBucketPathMapping;

    /** Deletion files corresponding to {@link #dataFiles}, in the same order. */
    @Nullable private List<DeletionFile> dataDeletionFiles;

    private boolean rawConvertible;

    public ChainSplit(
            BinaryRow logicalPartition,
            List<DataFileMeta> dataFiles,
            Map<String, String> fileBranchMapping,
            Map<String, String> fileBucketPathMapping,
            @Nullable List<DeletionFile> dataDeletionFiles) {
        this(
                logicalPartition,
                dataFiles,
                fileBranchMapping,
                fileBucketPathMapping,
                dataDeletionFiles,
                false);
    }

    public ChainSplit(
            BinaryRow logicalPartition,
            List<DataFileMeta> dataFiles,
            Map<String, String> fileBranchMapping,
            Map<String, String> fileBucketPathMapping,
            @Nullable List<DeletionFile> dataDeletionFiles,
            boolean rawConvertible) {
        this.logicalPartition = logicalPartition;
        this.dataFiles = dataFiles;
        this.fileBranchMapping = fileBranchMapping;
        this.fileBucketPathMapping = fileBucketPathMapping;
        this.dataDeletionFiles = dataDeletionFiles;
        this.rawConvertible = rawConvertible;
    }

    public BinaryRow logicalPartition() {
        return logicalPartition;
    }

    /** Returns the physical bucket shared by all files in this split. */
    public int bucket() {
        // Chain splits are built per bucket. Use the stored paths so older serialized splits
        // can also provide bucket metadata without changing the serialization format.
        checkState(!fileBucketPathMapping.isEmpty(), "No bucket path in chain split.");
        String bucketPath = fileBucketPathMapping.values().iterator().next();
        String bucketName = new Path(bucketPath).getName();
        checkState(
                bucketName.startsWith(BUCKET_PATH_PREFIX), "Invalid bucket path: %s", bucketPath);
        return Integer.parseInt(bucketName.substring(BUCKET_PATH_PREFIX.length()));
    }

    public List<DataFileMeta> dataFiles() {
        return dataFiles;
    }

    public Map<String, String> fileBranchMapping() {
        return fileBranchMapping;
    }

    public Map<String, String> fileBucketPathMapping() {
        return fileBucketPathMapping;
    }

    public boolean rawConvertible() {
        return rawConvertible;
    }

    /**
     * Creates a {@link ChainSplit} from a {@link DataSplit} where all data files belong to the same
     * branch.
     */
    public static ChainSplit from(DataSplit dataSplit, String branch) {
        HashMap<String, String> fileBranchMapping = new HashMap<>();
        HashMap<String, String> fileBucketPathMapping = new HashMap<>();
        for (DataFileMeta file : dataSplit.dataFiles()) {
            fileBranchMapping.put(file.fileName(), branch);
            fileBucketPathMapping.put(file.fileName(), dataSplit.bucketPath());
        }
        return new ChainSplit(
                dataSplit.partition(),
                dataSplit.dataFiles(),
                fileBranchMapping,
                fileBucketPathMapping,
                dataSplit.deletionFiles().orElse(null),
                !dataSplit.isStreaming() && dataSplit.rawConvertible());
    }

    @Override
    public Optional<List<DeletionFile>> deletionFiles() {
        return Optional.ofNullable(dataDeletionFiles);
    }

    @Override
    public long rowCount() {
        long sum = 0;
        for (DataFileMeta file : dataFiles) {
            sum += file.rowCount();
        }
        return sum;
    }

    @Override
    public OptionalLong mergedRowCount() {
        // Chain tables merge and deduplicate rows across snapshot and delta files by primary key,
        // so the post-merge row count cannot be determined from per-file metadata alone.
        // Returning empty prevents LIMIT pushdown from discarding splits based on an inaccurate
        // estimate.
        return OptionalLong.empty();
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        ChainSplit that = (ChainSplit) o;
        return rawConvertible == that.rawConvertible
                && Objects.equals(logicalPartition, that.logicalPartition)
                && Objects.equals(dataFiles, that.dataFiles);
    }

    @Override
    public int hashCode() {
        return Objects.hash(logicalPartition, dataFiles, rawConvertible);
    }

    @Override
    public String toString() {
        return "{"
                + "partition=hash-"
                + logicalPartition.hashCode()
                + ", files="
                + (dataFiles == null ? 0 : dataFiles.size())
                + ", branches="
                + fileBranchMapping.size()
                + ", bucketPaths="
                + fileBucketPathMapping.size()
                + ", rawConvertible="
                + rawConvertible
                + '}'
                + "@"
                + Integer.toHexString(hashCode());
    }

    private void writeObject(ObjectOutputStream out) throws IOException {
        serialize(new DataOutputViewStreamWrapper(out));
    }

    private void readObject(ObjectInputStream in) throws IOException, ClassNotFoundException {
        assign(deserialize(new DataInputViewStreamWrapper(in)));
    }

    protected void assign(ChainSplit other) {
        this.logicalPartition = other.logicalPartition;
        this.dataFiles = other.dataFiles;
        this.fileBranchMapping = other.fileBranchMapping;
        this.fileBucketPathMapping = other.fileBucketPathMapping;
        this.dataDeletionFiles = other.dataDeletionFiles;
        this.rawConvertible = other.rawConvertible;
    }

    public void serialize(DataOutputView out) throws IOException {
        out.writeInt(VERSION);

        SerializationUtils.serializeBinaryRow(logicalPartition, out);

        DataFileMetaSerializer dataFileSer = new DataFileMetaSerializer();
        int size = dataFiles == null ? 0 : dataFiles.size();
        out.writeInt(size);
        if (size > 0) {
            for (DataFileMeta file : dataFiles) {
                dataFileSer.serialize(file, out);
            }
        }

        out.writeInt(fileBucketPathMapping.size());
        for (Map.Entry<String, String> entry : fileBucketPathMapping.entrySet()) {
            out.writeUTF(entry.getKey());
            out.writeUTF(entry.getValue());
        }
        out.writeInt(fileBranchMapping.size());
        for (Map.Entry<String, String> entry : fileBranchMapping.entrySet()) {
            out.writeUTF(entry.getKey());
            out.writeUTF(entry.getValue());
        }

        // Serialize deletionFiles
        DeletionFile.serializeList(out, dataDeletionFiles);
        out.writeBoolean(rawConvertible);
    }

    public static ChainSplit deserialize(DataInputView in) throws IOException {
        int version = in.readInt();
        SerializationUtils.checkVersion(version, VERSION_1, VERSION, "ChainSplit");

        BinaryRow logicalPartition = SerializationUtils.deserializeBinaryRow(in);

        int n = SerializationUtils.readCount(in, "ChainSplit");
        List<DataFileMeta> dataFiles = new ArrayList<>(SerializationUtils.presizedCapacity(n));
        ObjectSerializer<DataFileMeta> dataFileSer =
                version <= 2
                        ? new DataFileMetaWriteColsLegacySerializer()
                        : new DataFileMetaSerializer();
        for (int i = 0; i < n; i++) {
            dataFiles.add(dataFileSer.deserialize(in));
        }

        int size = in.readInt();
        HashMap<String, String> fileBucketPathMapping = new HashMap<>();
        for (int i = 0; i < size; i++) {
            String key = in.readUTF();
            String value = in.readUTF();
            fileBucketPathMapping.put(key, value);
        }
        size = in.readInt();
        HashMap<String, String> fileBranchMapping = new HashMap<>();
        for (int i = 0; i < size; i++) {
            String key = in.readUTF();
            String value = in.readUTF();
            fileBranchMapping.put(key, value);
        }

        // Deserialize deletionFiles (only for version > 1)
        List<DeletionFile> deletionFiles = null;
        if (version > VERSION_1) {
            deletionFiles = DeletionFile.deserializeList(in, DeletionFile::deserialize);
        }

        boolean rawConvertible = version >= VERSION_4 && in.readBoolean();

        return new ChainSplit(
                logicalPartition,
                dataFiles,
                fileBranchMapping,
                fileBucketPathMapping,
                deletionFiles,
                rawConvertible);
    }
}
