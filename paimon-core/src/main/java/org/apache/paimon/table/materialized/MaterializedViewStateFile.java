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

package org.apache.paimon.table.materialized;

import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.serializer.InternalRowSerializer;
import org.apache.paimon.fs.Path;
import org.apache.paimon.index.IndexFile;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.io.DataInputViewStreamWrapper;
import org.apache.paimon.io.DataOutputViewStreamWrapper;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.types.RowType;

import java.io.IOException;

/** A typed intermediate row retained by the materialized view's index manifest. */
final class MaterializedViewStateFile extends IndexFile {

    static final String TYPE = "MATERIALIZED_VIEW_STATE";
    static final int BUCKET = 0;

    private final InternalRowSerializer serializer;

    MaterializedViewStateFile(FileStoreTable target, RowType rowType) {
        super(
                target.fileIO(),
                target.store().pathFactory().indexFileFactory(BinaryRow.EMPTY_ROW, BUCKET));
        this.serializer = new InternalRowSerializer(rowType);
    }

    InternalRow read(IndexFileMeta file) throws IOException {
        try (DataInputViewStreamWrapper input =
                new DataInputViewStreamWrapper(fileIO.newInputStream(path(file)))) {
            return serializer.deserialize(input);
        }
    }

    BinaryRow toBinaryRow(InternalRow row) {
        return serializer.toBinaryRow(row);
    }

    IndexFileMeta write(InternalRow row) throws IOException {
        Path path = pathFactory.newPath();
        try {
            try (DataOutputViewStreamWrapper output =
                    new DataOutputViewStreamWrapper(fileIO.newOutputStream(path, false))) {
                serializer.serialize(row, output);
            }
            return new IndexFileMeta(
                    TYPE,
                    path.getName(),
                    fileIO.getFileSize(path),
                    1,
                    null,
                    isExternalPath() ? path.toString() : null,
                    null);
        } catch (IOException | RuntimeException | Error failure) {
            fileIO.deleteQuietly(path);
            throw failure;
        }
    }
}
