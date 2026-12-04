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

package org.apache.paimon.hive.clone;

import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.format.SimpleStatsExtractor;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataFilePathFactory;
import org.apache.paimon.migrate.FileMetaUtils;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.utils.IOUtils;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.HashMap;
import java.util.Map;

/**
 * Copies the data files of a Hive table to a Paimon table as they are. It does not depend on an
 * engine, so Flink and Spark can share it. It keeps the path factory of each partition and the
 * stats extractor of each format. It is not thread safe, so use one copier for each task. A file
 * whose copy fails is deleted.
 */
public class HiveCloneFileCopier {

    private final FileIO sourceFileIO;
    private final FileStoreTable targetTable;
    private final Map<BinaryRow, DataFilePathFactory> pathFactories = new HashMap<>();
    private final Map<String, SimpleStatsExtractor> statsExtractors = new HashMap<>();

    public HiveCloneFileCopier(FileIO sourceFileIO, FileStoreTable targetTable) {
        this.sourceFileIO = sourceFileIO;
        this.targetTable = targetTable;
    }

    /**
     * Copies a file to a partition of the target table. The metadata is of the copy, because the
     * source may change after it is copied.
     *
     * @return the metadata of the copy, to commit it with {@link
     *     HiveCloneUtils#commitFiles(FileStoreTable, Map)}
     */
    public DataFileMeta copy(BinaryRow partition, Path path, String format) throws IOException {
        DataFilePathFactory pathFactory =
                pathFactories.computeIfAbsent(
                        partition,
                        k -> targetTable.store().pathFactory().createDataFilePathFactory(k, 0));
        Path targetFilePath = pathFactory.newPathFromExtension("." + format);
        FileIO targetFileIO = targetTable.fileIO();

        boolean created = false;
        boolean completed = false;
        try {
            try (InputStream in = sourceFileIO.newInputStream(path);
                    OutputStream out = targetFileIO.newOutputStream(targetFilePath, false)) {
                created = true;
                IOUtils.copyBytes(in, out, IOUtils.BLOCKSIZE, false);
            }

            SimpleStatsExtractor simpleStatsExtractor =
                    statsExtractors.computeIfAbsent(
                            format, f -> FileMetaUtils.createSimpleStatsExtractor(targetTable, f));
            DataFileMeta meta =
                    FileMetaUtils.constructFileMeta(
                            targetFilePath.getName(),
                            targetFileIO.getFileSize(targetFilePath),
                            targetFilePath,
                            simpleStatsExtractor,
                            targetFileIO,
                            targetTable);
            if (pathFactory.isExternalPath()) {
                // the file is not in the directory of the table, so the metadata must say where
                meta = meta.newExternalPath(targetFilePath.toString());
            }
            completed = true;
            return meta;
        } finally {
            // no commit will reference the file, so do not leave it in the table. Do not delete
            // a file which this copy did not create.
            if (created && !completed) {
                targetFileIO.deleteQuietly(targetFilePath);
            }
        }
    }
}
