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

package org.apache.paimon.operation;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.deletionvectors.DeletionVector;
import org.apache.paimon.format.FileFormatDiscover;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.io.ChainReadContext;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataFilePathFactory;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.source.ChainSplit;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.FileStorePathFactory;
import org.apache.paimon.utils.IOExceptionSupplier;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

/** A {@link RawFileSplitRead} that resolves branch-specific paths and schemas for chain splits. */
public class ChainRawFileSplitRead extends RawFileSplitRead {

    private final String currentBranch;
    private final Map<String, SchemaManager> branchSchemaManagers;

    @Nullable private ChainReadContext chainReadContext;

    public ChainRawFileSplitRead(
            FileIO fileIO,
            SchemaManager schemaManager,
            TableSchema schema,
            RowType rowType,
            Function<TableSchema, List<DataField>> fieldsExtractor,
            FileFormatDiscover formatDiscover,
            FileStorePathFactory pathFactory,
            CoreOptions coreOptions) {
        super(
                fileIO,
                schemaManager,
                schema,
                rowType,
                fieldsExtractor,
                formatDiscover,
                pathFactory,
                coreOptions);
        this.currentBranch = coreOptions.branch();
        String snapshotBranch = coreOptions.scanFallbackSnapshotBranch();
        String deltaBranch = coreOptions.scanFallbackDeltaBranch();
        this.branchSchemaManagers = new HashMap<>();
        this.branchSchemaManagers.put(
                snapshotBranch,
                snapshotBranch.equalsIgnoreCase(currentBranch)
                        ? schemaManager
                        : schemaManager.copyWithBranch(snapshotBranch));
        this.branchSchemaManagers.put(
                deltaBranch,
                deltaBranch.equalsIgnoreCase(currentBranch)
                        ? schemaManager
                        : schemaManager.copyWithBranch(deltaBranch));
    }

    @Override
    public RecordReader<InternalRow> createReader(Split s) throws IOException {
        if (!(s instanceof ChainSplit)) {
            return super.createReader(s);
        }
        ChainSplit chainSplit = (ChainSplit) s;
        ChainReadContext context =
                new ChainReadContext.Builder()
                        .withLogicalPartition(chainSplit.logicalPartition())
                        .withFileBucketPathMapping(chainSplit.fileBucketPathMapping())
                        .withFileBranchPathMapping(chainSplit.fileBranchMapping())
                        .build();
        this.chainReadContext = context;
        try {
            DataFilePathFactory dataFilePathFactory =
                    pathFactory.createChainReadDataFilePathFactory(context);
            Map<String, IOExceptionSupplier<DeletionVector>> dvFactories =
                    createDvFactories(
                            chainSplit.dataFiles(), chainSplit.deletionFiles().orElse(null));
            return createReader(
                    chainSplit.logicalPartition(),
                    dataFilePathFactory,
                    chainSplit.dataFiles(),
                    dvFactories);
        } finally {
            this.chainReadContext = null;
        }
    }

    @Override
    @Nullable
    protected String getFileBranch(DataFileMeta fileMeta) {
        return chainReadContext == null
                ? null
                : chainReadContext.fileBranchMapping().get(fileMeta.fileName());
    }

    @Override
    protected TableSchema getDataSchema(DataFileMeta fileMeta) {
        if (chainReadContext == null) {
            return super.getDataSchema(fileMeta);
        }
        String branch = chainReadContext.fileBranchMapping().get(fileMeta.fileName());
        if (currentBranch.equalsIgnoreCase(branch)) {
            return super.getDataSchema(fileMeta);
        }
        SchemaManager branchSchemaManager = branchSchemaManagers.get(branch);
        if (branchSchemaManager == null) {
            throw new RuntimeException("No schema manager found for branch: " + branch);
        }
        return branchSchemaManager.schema(fileMeta.schemaId());
    }
}
