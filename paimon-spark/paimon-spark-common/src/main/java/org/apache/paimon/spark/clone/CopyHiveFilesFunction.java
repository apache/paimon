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
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.hive.clone.HiveCloneFileCopier;
import org.apache.paimon.hive.clone.HiveCloneUtils;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataFileMetaSerializer;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.utils.SerializationUtils;

import org.apache.spark.api.java.function.FlatMapFunction;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;

import scala.Tuple2;

/**
 * Copies the files of a Hive table to a Paimon table as they are. For each file, it returns the
 * serialized partition and the serialized metadata of the copy. If it fails, it deletes the files
 * it copied.
 */
public class CopyHiveFilesFunction
        implements FlatMapFunction<Iterator<HiveCloneFile>, Tuple2<byte[], byte[]>> {

    private static final long serialVersionUID = 1L;

    private final FileIO sourceFileIO;
    private final FileStoreTable targetTable;
    private final String cloneId;

    public CopyHiveFilesFunction(FileIO sourceFileIO, FileStoreTable targetTable, String cloneId) {
        this.sourceFileIO = sourceFileIO;
        this.targetTable = targetTable;
        this.cloneId = cloneId;
    }

    @Override
    public Iterator<Tuple2<byte[], byte[]>> call(Iterator<HiveCloneFile> files) throws Exception {
        HiveCloneFileCopier copier = new HiveCloneFileCopier(sourceFileIO, targetTable, cloneId);
        Map<BinaryRow, List<DataFileMeta>> copied = new HashMap<>();
        boolean completed = false;
        try {
            while (files.hasNext()) {
                HiveCloneFile file = files.next();
                BinaryRow partition = file.partition();
                copied.computeIfAbsent(partition, k -> new ArrayList<>())
                        .add(copier.copy(partition, file.path(), file.format()));
            }

            DataFileMetaSerializer serializer = new DataFileMetaSerializer();
            List<Tuple2<byte[], byte[]>> result = new ArrayList<>();
            for (Map.Entry<BinaryRow, List<DataFileMeta>> entry : copied.entrySet()) {
                byte[] partition = SerializationUtils.serializeBinaryRow(entry.getKey());
                for (DataFileMeta meta : entry.getValue()) {
                    result.add(new Tuple2<>(partition, serializer.serializeToBytes(meta)));
                }
            }
            completed = true;
            return result.iterator();
        } finally {
            // the task returns all of its files or none, so the files of a failed task are not
            // referenced by anything
            if (!completed) {
                HiveCloneUtils.deleteFiles(targetTable, copied);
            }
        }
    }
}
