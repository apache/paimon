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

package org.apache.paimon.flink.clone.files;

import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.hive.clone.HiveCloneFileCopier;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.table.FileStoreTable;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;

import java.util.HashMap;
import java.util.Map;

/** Clone files for table. */
public class CloneFilesFunction extends CloneFilesProcessFunction<CloneFileInfo, DataFileInfo> {

    private static final long serialVersionUID = 1L;

    private transient Map<Identifier, HiveCloneFileCopier> copiers;

    public CloneFilesFunction(
            Map<String, String> sourceCatalogConfig, Map<String, String> targetCatalogConfig) {
        super(sourceCatalogConfig, targetCatalogConfig);
    }

    @Override
    public void open(Configuration conf) throws Exception {
        super.open(conf);
        this.copiers = new HashMap<>();
    }

    @Override
    public void processElement(
            CloneFileInfo cloneFileInfo,
            ProcessFunction<CloneFileInfo, DataFileInfo>.Context context,
            Collector<DataFileInfo> collector)
            throws Exception {
        Identifier identifier = cloneFileInfo.identifier();
        BinaryRow partition = cloneFileInfo.partition();

        HiveCloneFileCopier copier =
                copiers.computeIfAbsent(
                        identifier,
                        k ->
                                new HiveCloneFileCopier(
                                        hiveCatalog.fileIO(), (FileStoreTable) getTable(k)));
        DataFileMeta dataFileMeta =
                copier.copy(
                        partition,
                        cloneFileInfo.path(),
                        cloneFileInfo.fileSize(),
                        cloneFileInfo.format());

        collector.collect(
                new DataFileInfo(
                        identifier, partition, dataFileSerializer.serializeToBytes(dataFileMeta)));
    }
}
