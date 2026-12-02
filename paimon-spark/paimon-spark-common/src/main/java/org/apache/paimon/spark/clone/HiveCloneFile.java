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

package org.apache.paimon.spark.clone;

import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.fs.Path;
import org.apache.paimon.hive.clone.HivePartitionFiles;
import org.apache.paimon.utils.SerializationUtils;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

/** A file of a Hive table to copy, with the partition it belongs to. */
public class HiveCloneFile implements Serializable {

    private static final long serialVersionUID = 1L;

    private final byte[] partition;
    private final Path path;
    private final long fileSize;
    private final String format;

    public HiveCloneFile(byte[] partition, Path path, long fileSize, String format) {
        this.partition = partition;
        this.path = path;
        this.fileSize = fileSize;
        this.format = format;
    }

    /** The serialized partition, as spark ships it to executors. */
    public byte[] serializedPartition() {
        return partition;
    }

    public BinaryRow partition() {
        return SerializationUtils.deserializeBinaryRow(partition);
    }

    public Path path() {
        return path;
    }

    public long fileSize() {
        return fileSize;
    }

    public String format() {
        return format;
    }

    public static List<HiveCloneFile> fromPartitions(List<HivePartitionFiles> partitions) {
        List<HiveCloneFile> files = new ArrayList<>();
        for (HivePartitionFiles partition : partitions) {
            byte[] serializedPartition =
                    SerializationUtils.serializeBinaryRow(partition.partition());
            for (int i = 0; i < partition.paths().size(); i++) {
                files.add(
                        new HiveCloneFile(
                                serializedPartition,
                                partition.paths().get(i),
                                partition.fileSizes().get(i),
                                partition.format()));
            }
        }
        // a fixed order, so that a retry copies the same files in the same tasks
        files.sort(Comparator.comparing(HiveCloneFile::path));
        return files;
    }
}
