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

package org.apache.paimon.format.lance.jni;

import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.ExceptionUtils;

import com.lancedb.lance.file.LanceFileReader;
import com.lancedb.lance.util.Range;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.ipc.ArrowReader;
import org.apache.arrow.vector.types.pojo.Field;

import javax.annotation.Nullable;

import java.io.EOFException;
import java.io.IOException;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/** Wrapper for Native Lance Reader. */
public class LanceReader {

    private RootAllocator rootAllocator;
    private LanceFileReader reader;
    private ArrowReader arrowReader;

    public LanceReader(
            String path,
            RowType projectedRowType,
            @Nullable List<Range> ranges,
            int batchSize,
            Map<String, String> storageOptions) {
        this.rootAllocator = new RootAllocator();
        try {
            this.reader = LanceFileReader.open(path, storageOptions, rootAllocator);
            // Filter to only read columns that exist in the file schema.
            // Virtual columns like _ROW_ID and _SEQUENCE_NUMBER are added by the framework
            // but do not physically exist in the file.
            Set<String> fileFieldNames =
                    reader.schema().getFields().stream()
                            .map(Field::getName)
                            .collect(Collectors.toSet());
            List<String> existingFields =
                    projectedRowType.getFieldNames().stream()
                            .filter(fileFieldNames::contains)
                            .collect(Collectors.toList());
            if (existingFields.isEmpty()) {
                // Read at least one column to get the correct row count.
                // ArrowBatchReader maps by name; unmatched projected fields become null.
                existingFields = Collections.singletonList(fileFieldNames.iterator().next());
            }
            this.arrowReader = reader.readAll(existingFields, ranges, batchSize);
        } catch (Throwable failure) {
            try {
                close();
            } catch (Throwable closeFailure) {
                ExceptionUtils.firstOrSuppressed(closeFailure, failure);
            }
            ExceptionUtils.rethrow(failure, "Failed to open Lance file: " + path);
        }
    }

    public VectorSchemaRoot readBatch() throws IOException {
        if (arrowReader.loadNextBatch()) {
            return arrowReader.getVectorSchemaRoot();
        } else {
            throw new EOFException("End of file reached");
        }
    }

    public void close() throws IOException {
        AutoCloseable[] resources = {arrowReader, reader, rootAllocator};
        arrowReader = null;
        reader = null;
        rootAllocator = null;

        Throwable failure = null;
        for (AutoCloseable resource : resources) {
            if (resource != null) {
                try {
                    resource.close();
                } catch (Throwable closeFailure) {
                    failure = ExceptionUtils.firstOrSuppressed(closeFailure, failure);
                }
            }
        }
        if (failure != null) {
            ExceptionUtils.rethrowIOException(failure);
        }
    }
}
