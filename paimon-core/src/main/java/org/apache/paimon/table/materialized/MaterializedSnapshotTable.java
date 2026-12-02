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

import org.apache.paimon.Snapshot;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.DelegatedFileStoreTable;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.AppendBatchTableScan;
import org.apache.paimon.table.source.DataTableScan;

import java.util.Map;

/** A materialized input whose tag snapshot has already been resolved. */
final class MaterializedSnapshotTable extends DelegatedFileStoreTable {

    private final Snapshot snapshot;

    MaterializedSnapshotTable(FileStoreTable table, Snapshot snapshot) {
        super(table);
        this.snapshot = snapshot;
    }

    @Override
    public DataTableScan newScan() {
        return newScan(FileStoreTable::newSnapshotReader);
    }

    @Override
    public DataTableScan newScan(SnapshotReaderFactory factory) {
        // Refresh reads all selected rows, without consulting a potentially newer global index.
        AppendBatchTableScan scan =
                new AppendBatchTableScan(
                        schema(),
                        schemaManager(),
                        coreOptions(),
                        factory.create(wrapped),
                        catalogEnvironment().tableQueryAuth(coreOptions()));
        scan.withStartingSnapshot(snapshot);
        return scan;
    }

    @Override
    public FileStoreTable copy(Map<String, String> options) {
        return new MaterializedSnapshotTable(wrapped.copyWithoutTimeTravel(options), snapshot);
    }

    @Override
    public FileStoreTable copyWithoutTimeTravel(Map<String, String> options) {
        return copy(options);
    }

    @Override
    public FileStoreTable copy(TableSchema schema) {
        return new MaterializedSnapshotTable(wrapped.copy(schema), snapshot);
    }

    @Override
    public FileStoreTable copyWithoutQueryAuth() {
        return new MaterializedSnapshotTable(wrapped.copyWithoutQueryAuth(), snapshot);
    }

    @Override
    public FileStoreTable switchToBranch(String branch) {
        throw new UnsupportedOperationException("A materialized tag input keeps its branch.");
    }

    @Override
    public FileStoreTable copyWithLatestSchema() {
        throw new UnsupportedOperationException("A materialized tag input keeps its read schema.");
    }
}
