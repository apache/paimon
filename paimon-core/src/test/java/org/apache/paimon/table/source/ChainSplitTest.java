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
import org.apache.paimon.data.BinaryRowWriter;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataFileMetaSerializer;
import org.apache.paimon.io.DataFileTestDataGenerator;
import org.apache.paimon.io.DataInputDeserializer;
import org.apache.paimon.io.DataOutputSerializer;
import org.apache.paimon.utils.InstantiationUtil;
import org.apache.paimon.utils.SerializationUtils;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** Test for {@link ChainSplit}. */
public class ChainSplitTest {

    @Test
    public void testChainSplitSerde() throws IOException, ClassNotFoundException {
        BinaryRow logicalPartition = new BinaryRow(1);
        BinaryRowWriter writer = new BinaryRowWriter(logicalPartition);
        writer.writeString(0, BinaryString.fromString("20251202"));
        DataFileTestDataGenerator gen = DataFileTestDataGenerator.builder().build();
        List<DataFileMeta> dataFiles = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            dataFiles.add(gen.next().meta);
        }
        Map<String, String> fileBucketPathMapping = new HashMap<>();
        Map<String, String> fileBranchMapping = new HashMap<>();
        for (DataFileMeta dataFile : dataFiles) {
            fileBucketPathMapping.put(dataFile.fileName(), "dt=20251202/bucket-7");
            fileBranchMapping.put(dataFile.fileName(), "branch_0");
        }
        ChainSplit split =
                new ChainSplit(
                        logicalPartition,
                        dataFiles,
                        fileBranchMapping,
                        fileBucketPathMapping,
                        null);
        byte[] bytes = InstantiationUtil.serializeObject(split);
        ChainSplit newSplit =
                InstantiationUtil.deserializeObject(bytes, ChainSplit.class.getClassLoader());
        assertThat(fileBucketPathMapping).isEqualTo(newSplit.fileBucketPathMapping());
        assertThat(fileBranchMapping).isEqualTo(newSplit.fileBranchMapping());
        assertThat(newSplit.deletionFiles()).isEmpty();
        assertThat(newSplit.bucket()).isEqualTo(7);
        assertThat(newSplit).isEqualTo(split);
    }

    @Test
    public void testChainSplitSerdeWithDeletionFiles() throws IOException, ClassNotFoundException {
        BinaryRow logicalPartition = new BinaryRow(1);
        BinaryRowWriter writer = new BinaryRowWriter(logicalPartition);
        writer.writeString(0, BinaryString.fromString("20251202"));
        DataFileTestDataGenerator gen = DataFileTestDataGenerator.builder().build();
        List<DataFileMeta> dataFiles = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            dataFiles.add(gen.next().meta);
        }
        Map<String, String> fileBucketPathMapping = new HashMap<>();
        Map<String, String> fileBranchMapping = new HashMap<>();
        List<DeletionFile> deletionFiles =
                Arrays.asList(
                        new DeletionFile("dv1", 0, 100, 1L),
                        null,
                        new DeletionFile("dv3", 0, 50, 1L));
        for (DataFileMeta dataFile : dataFiles) {
            fileBucketPathMapping.put(dataFile.fileName(), "dt=20251202/bucket-7");
            fileBranchMapping.put(dataFile.fileName(), "branch_0");
        }
        ChainSplit split =
                new ChainSplit(
                        logicalPartition,
                        dataFiles,
                        fileBranchMapping,
                        fileBucketPathMapping,
                        deletionFiles);
        byte[] bytes = InstantiationUtil.serializeObject(split);
        ChainSplit newSplit =
                InstantiationUtil.deserializeObject(bytes, ChainSplit.class.getClassLoader());
        assertThat(fileBucketPathMapping).isEqualTo(newSplit.fileBucketPathMapping());
        assertThat(fileBranchMapping).isEqualTo(newSplit.fileBranchMapping());
        assertThat(newSplit.deletionFiles().isPresent());
        assertThat(newSplit.deletionFiles().get()).isEqualTo(deletionFiles);
        assertThat(newSplit.bucket()).isEqualTo(7);
        assertThat(newSplit).isEqualTo(split);
    }

    @Test
    public void testBucketFromDataSplit() {
        DataFileMeta file = DataFileTestDataGenerator.builder().build().next().meta;
        DataSplit dataSplit =
                DataSplit.builder()
                        .withPartition(BinaryRow.EMPTY_ROW)
                        .withBucket(3)
                        .withBucketPath(
                                "file:/warehouse/branch/branch-snapshot/dt=20251202/bucket-3")
                        .withDataFiles(Collections.singletonList(file))
                        .build();
        assertThat(ChainSplit.from(dataSplit, "snapshot").bucket()).isEqualTo(3);
    }

    @Test
    public void testRawConvertiblePropagationAndSerde() throws IOException, ClassNotFoundException {
        DataFileMeta file = DataFileTestDataGenerator.builder().build().next().meta;
        DataSplit rawBatchSplit =
                DataSplit.builder()
                        .withPartition(BinaryRow.EMPTY_ROW)
                        .withBucket(1)
                        .withBucketPath("file:/warehouse/branch/branch-snapshot/bucket-1")
                        .withDataFiles(Collections.singletonList(file))
                        .rawConvertible(true)
                        .build();
        ChainSplit rawChainSplit = ChainSplit.from(rawBatchSplit, "snapshot");
        assertThat(rawChainSplit.rawConvertible()).isTrue();

        byte[] bytes = InstantiationUtil.serializeObject(rawChainSplit);
        ChainSplit restored =
                InstantiationUtil.deserializeObject(bytes, ChainSplit.class.getClassLoader());
        assertThat(restored.rawConvertible()).isTrue();
        assertThat(restored).isEqualTo(rawChainSplit);

        DataSplit streamingSplit =
                DataSplit.builder()
                        .withPartition(BinaryRow.EMPTY_ROW)
                        .withBucket(1)
                        .withBucketPath("file:/warehouse/branch/branch-snapshot/bucket-1")
                        .withDataFiles(Collections.singletonList(file))
                        .rawConvertible(true)
                        .isStreaming(true)
                        .build();
        assertThat(ChainSplit.from(streamingSplit, "snapshot").rawConvertible()).isFalse();
    }

    @Test
    public void testDeserializeLegacyVersion3DefaultsRawConvertibleFalse() throws IOException {
        BinaryRow logicalPartition = new BinaryRow(1);
        BinaryRowWriter writer = new BinaryRowWriter(logicalPartition);
        writer.writeString(0, BinaryString.fromString("20251202"));
        DataFileMeta file = DataFileTestDataGenerator.builder().build().next().meta;

        DataOutputSerializer out = new DataOutputSerializer(256);
        out.writeInt(3);
        SerializationUtils.serializeBinaryRow(logicalPartition, out);
        out.writeInt(1);
        new DataFileMetaSerializer().serialize(file, out);
        out.writeInt(1);
        out.writeUTF(file.fileName());
        out.writeUTF("dt=20251202/bucket-0");
        out.writeInt(1);
        out.writeUTF(file.fileName());
        out.writeUTF("snapshot");
        DeletionFile.serializeList(out, null);

        ChainSplit restored =
                ChainSplit.deserialize(new DataInputDeserializer(out.getCopyOfBuffer()));
        assertThat(restored.rawConvertible()).isFalse();
        assertThat(restored.dataFiles()).containsExactly(file);
        assertThat(restored.fileBranchMapping()).containsEntry(file.fileName(), "snapshot");
    }
}
