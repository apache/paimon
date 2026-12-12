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

import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.catalog.StagedTableReplace;
import org.apache.paimon.catalog.TableMetadata;
import org.apache.paimon.iceberg.IcebergCommitCallback;
import org.apache.paimon.partition.Partition;
import org.apache.paimon.rest.requests.ReplaceTableRequest;
import org.apache.paimon.rest.requests.RollbackStagedReplaceRequest;
import org.apache.paimon.rest.responses.ErrorResponse;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.TableSnapshot;
import org.apache.paimon.utils.SnapshotManager;

import okhttp3.mockwebserver.MockResponse;

import javax.annotation.Nullable;

import java.util.ConcurrentModificationException;
import java.util.List;
import java.util.Objects;

import static org.apache.paimon.rest.RESTCatalogServerUtils.parseRequest;
import static org.apache.paimon.rest.RESTCatalogServerUtils.validatePermissionsForSchema;
import static org.apache.paimon.rest.RESTCatalogServerUtils.validatePoliciesForSchema;

/** Replace and staged-replace route helper for {@link RESTCatalogServer}. */
public final class RESTCatalogServerReplaceUtil {

    public static volatile boolean stagedReplaceSuccessThrowException = false;

    private RESTCatalogServerReplaceUtil() {}

    static MockResponse handleReplace(RESTCatalogServer server, Identifier identifier, String data)
            throws Exception {
        ReplaceTableRequest requestBody = parseRequest(data, ReplaceTableRequest.class);
        Schema newSchema = requestBody.getSchema();
        TableMetadata tableMetadata = server.tableMetadataStore.get(identifier.getFullName());
        if (tableMetadata == null) {
            ErrorResponse conflict =
                    checkPreconditions(identifier, requestBody, null, null, server.catalog);
            return server.mockResponse(conflict, 409);
        }
        synchronized (server.policyLock(tableMetadata.uuid())) {
            TableMetadata current = server.tableMetadataStore.get(identifier.getFullName());
            ErrorResponse conflict =
                    checkPreconditions(
                            identifier, requestBody, tableMetadata, current, server.catalog);
            if (conflict != null) {
                return server.mockResponse(conflict, 409);
            }
            TableSchema replacementSchema =
                    server.createTableMetadata(
                                    identifier,
                                    current.schema().id() + 1,
                                    newSchema,
                                    current.uuid(),
                                    current.isExternal())
                            .schema();
            validatePoliciesForSchema(
                    identifier, current.uuid(), replacementSchema, server.policyStore);
            validatePermissionsForSchema(
                    identifier, current.schema(), replacementSchema, server.permissionStore);
            if (server.isFormatTable(current.schema().toSchema())
                    || server.isFormatTable(newSchema)) {
                throw new UnsupportedOperationException(
                        "replaceTable does not support format tables.");
            }
            ErrorResponse commitConflict =
                    executeReplace(
                            server.catalog,
                            identifier,
                            current,
                            newSchema,
                            replacementSchema,
                            requestBody);
            if (commitConflict != null) {
                return server.mockResponse(commitConflict, 409);
            }
            TableSchema replacedSchema = server.catalog.loadTableSchema(identifier);
            server.permissionStore.evolveTableColumns(identifier, current.schema(), replacedSchema);
            TableMetadata newTableMetadata =
                    server.createTableMetadata(
                            identifier, replacedSchema, current.uuid(), current.isExternal());
            server.tableMetadataStore.put(identifier.getFullName(), newTableMetadata);
            FileStoreTable table = (FileStoreTable) server.catalog.getTable(identifier);
            Snapshot truncateSnapshot = table.snapshotManager().latestSnapshot();
            if (truncateSnapshot != null) {
                TableSnapshot snapshotEntry = new TableSnapshot(truncateSnapshot, 0L, 0L, 0L, 0L);
                server.tableLatestSnapshotStore.put(identifier.getFullName(), snapshotEntry);
                server.tableWithSnapshotId2SnapshotStore.put(
                        server.geTableFullNameWithSnapshotId(identifier, truncateSnapshot.id()),
                        snapshotEntry);
            } else {
                server.tableLatestSnapshotStore.remove(identifier.getFullName());
            }
            List<Partition> removedPartitions =
                    server.tablePartitionsStore.remove(identifier.getFullName());
            String partitionBackupKey = current.uuid() + ":" + replacedSchema.id();
            if (removedPartitions != null) {
                server.previousReplacedPartitionsStore.put(partitionBackupKey, removedPartitions);
            } else {
                server.previousReplacedPartitionsStore.remove(partitionBackupKey);
            }
        }
        if (Boolean.TRUE.equals(requestBody.getCheckExpectedSnapshot())
                && stagedReplaceSuccessThrowException) {
            stagedReplaceSuccessThrowException = false;
            return server.mockResponse(
                    new ErrorResponse(
                            ErrorResponse.RESOURCE_TYPE_TABLE,
                            identifier.getTableName(),
                            "Service Failure",
                            500),
                    500);
        }
        return new MockResponse().setResponseCode(200);
    }

    static MockResponse handleRollbackStagedReplace(
            RESTCatalogServer server, Identifier identifier, String data) throws Exception {
        RollbackStagedReplaceRequest requestBody =
                parseRequest(data, RollbackStagedReplaceRequest.class);
        TableMetadata tableMetadata = server.tableMetadataStore.get(identifier.getFullName());
        if (tableMetadata == null) {
            throw new Catalog.TableNotExistException(identifier);
        }
        synchronized (server.policyLock(tableMetadata.uuid())) {
            TableMetadata current = server.tableMetadataStore.get(identifier.getFullName());
            ErrorResponse conflict =
                    rollbackStagedReplace(
                            server.catalog, identifier, tableMetadata, current, requestBody);
            if (conflict != null) {
                return server.mockResponse(conflict, 409);
            }
            TableSchema restoredSchema = server.catalog.loadTableSchema(identifier);
            server.permissionStore.evolveTableColumns(identifier, current.schema(), restoredSchema);
            TableMetadata restoredMetadata =
                    server.createTableMetadata(
                            identifier, restoredSchema, current.uuid(), current.isExternal());
            server.tableMetadataStore.put(identifier.getFullName(), restoredMetadata);
            FileStoreTable table = (FileStoreTable) server.catalog.getTable(identifier);
            if (requestBody.getPreviousSnapshotId() != null) {
                server.tableWithSnapshotId2SnapshotStore.remove(
                        server.geTableFullNameWithSnapshotId(
                                identifier, requestBody.getPreviousSnapshotId() + 1));
            }
            Snapshot restoredSnapshot = table.snapshotManager().latestSnapshot();
            if (restoredSnapshot != null) {
                String snapshotKey =
                        server.geTableFullNameWithSnapshotId(identifier, restoredSnapshot.id());
                TableSnapshot existingEntry =
                        server.tableWithSnapshotId2SnapshotStore.get(snapshotKey);
                server.tableLatestSnapshotStore.put(
                        identifier.getFullName(),
                        existingEntry != null
                                ? existingEntry
                                : new TableSnapshot(restoredSnapshot, 0L, 0L, 0L, 0L));
            } else {
                server.tableLatestSnapshotStore.remove(identifier.getFullName());
            }
            String partitionBackupKey = current.uuid() + ":" + requestBody.getReplacedSchemaId();
            List<Partition> restoredPartitions =
                    server.previousReplacedPartitionsStore.remove(partitionBackupKey);
            if (restoredPartitions != null) {
                server.tablePartitionsStore.put(identifier.getFullName(), restoredPartitions);
            }
        }
        return new MockResponse().setResponseCode(200);
    }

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

    @Nullable
    static ErrorResponse rollbackStagedReplace(
            Catalog catalog,
            Identifier identifier,
            @Nullable TableMetadata initial,
            @Nullable TableMetadata current,
            RollbackStagedReplaceRequest request)
            throws Exception {
        if (initial == null
                || current == null
                || !Objects.equals(current.uuid(), initial.uuid())
                || !Objects.equals(current.uuid(), request.getExpectedTableUuid())) {
            return conflict(
                    identifier, "Table UUID changed concurrently before staged replace rollback.");
        }
        if (current.schema().id() != request.getReplacedSchemaId()) {
            return conflict(
                    identifier,
                    "Table schema changed concurrently before staged replace rollback.");
        }
        Table loaded = catalog.getTable(identifier);
        if (!(loaded instanceof FileStoreTable)) {
            return conflict(
                    identifier, "Table type changed concurrently before staged replace rollback.");
        }
        FileStoreTable table = (FileStoreTable) loaded;
        SnapshotManager snapshotManager = table.snapshotManager();
        snapshotManager.invalidateCache();
        Long previousSnapshotId = request.getPreviousSnapshotId();
        if (previousSnapshotId == null) {
            if (snapshotManager.latestSnapshotId() != null) {
                return conflict(
                        identifier,
                        "Table snapshot advanced after staged replace; refusing rollback.");
            }
        } else {
            if (!snapshotManager.snapshotExists(previousSnapshotId)) {
                return conflict(
                        identifier,
                        "Pre-truncate snapshot expired before staged replace rollback; refusing rollback.");
            }
            long truncatedId = previousSnapshotId + 1;
            Snapshot latest = snapshotManager.latestSnapshot();
            if (latest == null
                    || latest.id() != truncatedId
                    || latest.operation() != Snapshot.Operation.TRUNCATE
                    || snapshotManager.snapshotExists(truncatedId + 1)) {
                return conflict(
                        identifier,
                        "Table snapshot advanced after staged replace; refusing rollback.");
            }
        }
        table.schemaManager()
                .rollbackTo(
                        request.getPreviousSchemaId(),
                        snapshotManager,
                        table.tagManager(),
                        table.changelogManager());
        if (previousSnapshotId != null) {
            long truncatedId = previousSnapshotId + 1;
            FileStoreTable restoredTable = table.copyWithLatestSchema();
            IcebergCommitCallback.markRetirePendingForRollback(restoredTable);
            snapshotManager.commitLatestHint(previousSnapshotId);
            snapshotManager.deleteSnapshot(truncatedId);
            snapshotManager.invalidateCache();
            IcebergCommitCallback.rollbackMetadataForTruncate(
                    restoredTable, previousSnapshotId, truncatedId);
        }
        return null;
    }

    private static ErrorResponse conflict(Identifier identifier, String message) {
        return new ErrorResponse(
                ErrorResponse.RESOURCE_TYPE_TABLE, identifier.getFullName(), message, 409);
    }
}
