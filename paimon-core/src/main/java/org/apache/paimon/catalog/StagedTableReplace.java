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

package org.apache.paimon.catalog;

import org.apache.paimon.fs.Path;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.FileStoreTable;

import javax.annotation.Nullable;

import java.net.URI;
import java.util.Objects;

/**
 * Validated in-place replacement plan and optimistic concurrency preconditions for staged {@code
 * REPLACE TABLE}.
 */
public class StagedTableReplace {

    private final FileStoreTable existingTable;
    private final String expectedUuid;
    private final Path expectedLocation;
    private final long expectedSchemaId;
    @Nullable private final Long expectedSnapshotId;
    private final Schema newSchema;
    private final TableSchema candidateTableSchema;

    public StagedTableReplace(
            FileStoreTable existingTable,
            String expectedUuid,
            Path expectedLocation,
            long expectedSchemaId,
            @Nullable Long expectedSnapshotId,
            Schema newSchema,
            TableSchema candidateTableSchema) {
        this.existingTable = Objects.requireNonNull(existingTable, "existingTable");
        this.expectedUuid = Objects.requireNonNull(expectedUuid, "expectedUuid");
        this.expectedLocation = Objects.requireNonNull(expectedLocation, "expectedLocation");
        this.expectedSchemaId = expectedSchemaId;
        this.expectedSnapshotId = expectedSnapshotId;
        this.newSchema = Objects.requireNonNull(newSchema, "newSchema");
        this.candidateTableSchema =
                Objects.requireNonNull(candidateTableSchema, "candidateTableSchema");
    }

    public FileStoreTable existingTable() {
        return existingTable;
    }

    public String expectedUuid() {
        return expectedUuid;
    }

    public Path expectedLocation() {
        return expectedLocation;
    }

    public long expectedSchemaId() {
        return expectedSchemaId;
    }

    @Nullable
    public Long expectedSnapshotId() {
        return expectedSnapshotId;
    }

    public Schema newSchema() {
        return newSchema;
    }

    public TableSchema candidateTableSchema() {
        return candidateTableSchema;
    }

    public StagedTableReplace withUpdatedSchema(
            Schema updatedSchema, TableSchema updatedCandidateSchema) {
        return new StagedTableReplace(
                existingTable,
                expectedUuid,
                expectedLocation,
                expectedSchemaId,
                expectedSnapshotId,
                updatedSchema,
                updatedCandidateSchema);
    }

    public static boolean isSameLocation(@Nullable Path first, @Nullable Path second) {
        if (Objects.equals(first, second)) {
            return true;
        }
        if (first == null || second == null) {
            return false;
        }
        URI uri1 = first.toUri();
        URI uri2 = second.toUri();
        if (isLocalFileUri(uri1) && isLocalFileUri(uri2)) {
            return Objects.equals(uri1.getPath(), uri2.getPath());
        }
        return false;
    }

    private static boolean isLocalFileUri(URI uri) {
        String scheme = uri.getScheme();
        return (scheme == null || scheme.isEmpty() || "file".equalsIgnoreCase(scheme))
                && uri.getAuthority() == null;
    }
}
