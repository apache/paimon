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

package org.apache.paimon.rest;

import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.catalog.StagedTableReplace;
import org.apache.paimon.catalog.TableMetadata;
import org.apache.paimon.rest.requests.ReplaceTableRequest;
import org.apache.paimon.rest.responses.ErrorResponse;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;

import javax.annotation.Nullable;

import java.util.ConcurrentModificationException;
import java.util.Objects;

/** Precondition validation helper for {@link RESTCatalogServer#replaceTableHandle}. */
final class RESTCatalogServerReplaceUtil {

    private RESTCatalogServerReplaceUtil() {}

    @Nullable
    static ErrorResponse checkPreconditions(
            Identifier identifier,
            ReplaceTableRequest request,
            @Nullable TableMetadata initial,
            @Nullable TableMetadata current,
            Catalog catalog)
            throws Catalog.TableNotExistException {
        if (initial == null || current == null || !Objects.equals(current.uuid(), initial.uuid())) {
            if (request.getExpectedTableUuid() != null) {
                return conflict(
                        identifier,
                        "Table was dropped or recreated concurrently during staged replace.");
            }
            throw new Catalog.TableNotExistException(identifier);
        }
        if (request.getExpectedTableUuid() != null
                && !Objects.equals(current.uuid(), request.getExpectedTableUuid())) {
            return conflict(identifier, "Table UUID changed concurrently during staged replace.");
        }
        if (request.getExpectedSchemaId() != null
                && current.schema().id() != request.getExpectedSchemaId()) {
            return conflict(identifier, "Table schema changed concurrently during staged replace.");
        }
        if (Boolean.TRUE.equals(request.getCheckExpectedSnapshot())) {
            Table loaded = catalog.getTable(identifier);
            Long actualSnapshotId =
                    loaded instanceof FileStoreTable
                            ? ((FileStoreTable) loaded).snapshotManager().latestSnapshotId()
                            : null;
            if (!Objects.equals(actualSnapshotId, request.getExpectedSnapshotId())) {
                return conflict(
                        identifier, "Table snapshot changed concurrently during staged replace.");
            }
        }
        return null;
    }

    @Nullable
    static ErrorResponse executeReplace(
            Catalog catalog,
            Identifier identifier,
            TableMetadata current,
            Schema newSchema,
            TableSchema replacementSchema,
            ReplaceTableRequest request)
            throws Catalog.TableNotExistException {
        boolean hasPreconditions =
                request.getExpectedTableUuid() != null
                        || request.getExpectedSchemaId() != null
                        || Boolean.TRUE.equals(request.getCheckExpectedSnapshot());
        if (!hasPreconditions) {
            catalog.replaceTable(identifier, newSchema, false);
            return null;
        }
        Table loaded = catalog.getTable(identifier);
        if (!(loaded instanceof FileStoreTable)) {
            catalog.replaceTable(identifier, newSchema, false);
            return null;
        }
        FileStoreTable existing = (FileStoreTable) loaded;
        long expectedSchemaId =
                request.getExpectedSchemaId() != null
                        ? request.getExpectedSchemaId()
                        : current.schema().id();
        Long expectedSnapshotId =
                Boolean.TRUE.equals(request.getCheckExpectedSnapshot())
                        ? request.getExpectedSnapshotId()
                        : existing.snapshotManager().latestSnapshotId();
        StagedTableReplace staged =
                new StagedTableReplace(
                        existing,
                        existing.uuid(),
                        existing.location(),
                        expectedSchemaId,
                        expectedSnapshotId,
                        newSchema,
                        replacementSchema);
        try {
            catalog.commitStagedReplace(identifier, staged);
            return null;
        } catch (ConcurrentModificationException e) {
            return conflict(identifier, e.getMessage());
        }
    }

    private static ErrorResponse conflict(Identifier identifier, String message) {
        return new ErrorResponse(
                ErrorResponse.RESOURCE_TYPE_TABLE, identifier.getFullName(), message, 409);
    }
}
