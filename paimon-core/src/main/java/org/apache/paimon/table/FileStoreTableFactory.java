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

package org.apache.paimon.table;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.FileSystemSchemaManager;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.utils.ChainTableUtils;
import org.apache.paimon.utils.StringUtils;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

import static org.apache.paimon.CoreOptions.PATH;

/** Factory to create {@link FileStoreTable}. */
public class FileStoreTableFactory {

    private static final Logger LOG = LoggerFactory.getLogger(FileStoreTableFactory.class);

    public static FileStoreTable create(CatalogContext context) {
        FileIO fileIO;
        try {
            fileIO = FileIO.get(CoreOptions.path(context.options()), context);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return create(fileIO, context.options());
    }

    public static FileStoreTable create(FileIO fileIO, Path path) {
        Options options = new Options();
        options.set(PATH, path.toString());
        return create(fileIO, options);
    }

    public static FileStoreTable create(FileIO fileIO, Options options) {
        Path tablePath = CoreOptions.path(options);
        String branchName = CoreOptions.branch(options.toMap());
        TableSchema tableSchema =
                new FileSystemSchemaManager(fileIO, tablePath, branchName)
                        .latest()
                        .orElseThrow(
                                () ->
                                        new IllegalArgumentException(
                                                "Schema file not found in location "
                                                        + tablePath
                                                        + ". Please create table first."));

        return create(fileIO, tablePath, tableSchema, options, CatalogEnvironment.empty());
    }

    public static FileStoreTable create(FileIO fileIO, Path tablePath, TableSchema tableSchema) {
        return create(fileIO, tablePath, tableSchema, new Options(), CatalogEnvironment.empty());
    }

    public static FileStoreTable create(
            FileIO fileIO,
            Path tablePath,
            TableSchema tableSchema,
            CatalogEnvironment catalogEnvironment) {
        return create(fileIO, tablePath, tableSchema, new Options(), catalogEnvironment);
    }

    public static FileStoreTable create(
            FileIO fileIO,
            Path tablePath,
            TableSchema tableSchema,
            Options dynamicOptions,
            CatalogEnvironment catalogEnvironment) {
        // A runtime schema can carry selectors from a previous copy. Forward them to every
        // branch, allowing explicit overrides to replace or clear them.
        if (!Collections.disjoint(tableSchema.options().keySet(), CoreOptions.TIME_TRAVEL_KEYS)) {
            Map<String, String> selectors = new HashMap<>(tableSchema.options());
            selectors.keySet().retainAll(CoreOptions.TIME_TRAVEL_KEYS);
            dynamicOptions = new Options(selectors, dynamicOptions);
        }

        FileStoreTable table =
                createWithoutFallbackBranch(
                        fileIO, tablePath, tableSchema, dynamicOptions, catalogEnvironment);

        Options options = new Options(table.options());
        String fallbackBranch = options.get(CoreOptions.SCAN_FALLBACK_BRANCH);
        String primaryBranch = options.get(CoreOptions.SCAN_PRIMARY_BRANCH);
        if (ChainTableUtils.isChainTable(options.toMap())) {
            table = createChainTable(table, fileIO, tablePath, dynamicOptions, catalogEnvironment);
        } else if (!StringUtils.isNullOrWhitespaceOnly(fallbackBranch)) {
            FileStoreTable otherTable =
                    createOtherBranchTable(fileIO, tablePath, fallbackBranch, catalogEnvironment);
            if (otherTable != null) {
                table =
                        new FallbackReadFileStoreTable(table, otherTable, true)
                                .copy(dynamicOptions.toMap());
            } else {
                LOG.error("Fallback branch {} not found for table {}", fallbackBranch, tablePath);
            }
        } else if (!StringUtils.isNullOrWhitespaceOnly(primaryBranch)) {
            FileStoreTable otherTable =
                    createOtherBranchTable(fileIO, tablePath, primaryBranch, catalogEnvironment);
            if (otherTable != null) {
                table =
                        new FallbackReadFileStoreTable(table, otherTable, false)
                                .copy(dynamicOptions.toMap());
            } else {
                LOG.error("Primary branch {} not found for table {}", primaryBranch, tablePath);
            }
        }

        return table;
    }

    public static FileStoreTable createChainTable(
            FileStoreTable table,
            FileIO fileIO,
            Path tablePath,
            Options dynamicOptions,
            CatalogEnvironment catalogEnvironment) {
        String scanFallbackSnapshotBranch =
                table.options().get(CoreOptions.SCAN_FALLBACK_SNAPSHOT_BRANCH.key());
        String scanFallbackDeltaBranch =
                table.options().get(CoreOptions.SCAN_FALLBACK_DELTA_BRANCH.key());
        String currentBranch = table.schema().options().get(CoreOptions.BRANCH.key());
        if (scanFallbackSnapshotBranch == null || scanFallbackDeltaBranch == null) {
            return table;
        }

        boolean scanSnapshotBranch = scanFallbackSnapshotBranch.equalsIgnoreCase(currentBranch);
        boolean scanDeltaBranch = scanFallbackDeltaBranch.equalsIgnoreCase(currentBranch);
        LOG.info(
                "Create chain table, tbl path {}, snapshotBranch {}, deltaBranch{}, currentBranch {} "
                        + "scanSnapshotBranch{} scanDeltaBranch {}.",
                tablePath,
                scanFallbackSnapshotBranch,
                scanFallbackDeltaBranch,
                currentBranch,
                scanSnapshotBranch,
                scanDeltaBranch);
        if (scanSnapshotBranch || scanDeltaBranch) {
            return table;
        }

        Options snapshotBranchOptions = new Options(dynamicOptions.toMap());
        snapshotBranchOptions.set(CoreOptions.BRANCH, scanFallbackSnapshotBranch);
        Optional<TableSchema> snapshotSchema =
                new FileSystemSchemaManager(fileIO, tablePath, scanFallbackSnapshotBranch).latest();
        AbstractFileStoreTable snapshotTable =
                (AbstractFileStoreTable)
                        createWithoutFallbackBranch(
                                fileIO,
                                tablePath,
                                snapshotSchema.get(),
                                snapshotBranchOptions,
                                branchCatalogEnvironment(
                                        catalogEnvironment, scanFallbackSnapshotBranch));
        Options deltaBranchOptions = new Options(dynamicOptions.toMap());
        deltaBranchOptions.set(CoreOptions.BRANCH, scanFallbackDeltaBranch);
        Optional<TableSchema> deltaSchema =
                new FileSystemSchemaManager(fileIO, tablePath, scanFallbackDeltaBranch).latest();
        AbstractFileStoreTable deltaTable =
                (AbstractFileStoreTable)
                        createWithoutFallbackBranch(
                                fileIO,
                                tablePath,
                                deltaSchema.get(),
                                deltaBranchOptions,
                                branchCatalogEnvironment(
                                        catalogEnvironment, scanFallbackDeltaBranch));
        FileStoreTable chainGroupFileStoreTable =
                new ChainGroupReadTable(snapshotTable, deltaTable);
        return new ChainTableFileStoreTable(table, chainGroupFileStoreTable);
    }

    private static FileStoreTable createOtherBranchTable(
            FileIO fileIO,
            Path tablePath,
            String branchName,
            CatalogEnvironment catalogEnvironment) {
        // Apply dynamic options after wrapping so snapshot IDs are aligned across branches.
        Options branchOptions = new Options();
        branchOptions.set(CoreOptions.BRANCH, branchName);
        Optional<TableSchema> schema =
                new FileSystemSchemaManager(fileIO, tablePath, branchName).latest();
        if (schema.isPresent()) {
            Identifier identifier = catalogEnvironment.identifier();
            CatalogEnvironment branchCatalogEnvironment = catalogEnvironment;
            if (identifier != null) {
                branchCatalogEnvironment =
                        catalogEnvironment.copy(
                                new Identifier(
                                        identifier.getDatabaseName(),
                                        identifier.getObjectName(),
                                        branchName));
            }
            return createWithoutFallbackBranch(
                    fileIO, tablePath, schema.get(), branchOptions, branchCatalogEnvironment);
        }
        return null;
    }

    private static CatalogEnvironment branchCatalogEnvironment(
            CatalogEnvironment catalogEnvironment, String branchName) {
        Identifier identifier = catalogEnvironment.identifier();
        if (identifier == null) {
            return catalogEnvironment;
        }
        // Catalog snapshot reads must use the same branch as the table options.
        return catalogEnvironment.copy(
                new Identifier(
                        identifier.getDatabaseName(), identifier.getTableName(), branchName));
    }

    public static FileStoreTable createWithoutFallbackBranch(
            FileIO fileIO,
            Path tablePath,
            TableSchema tableSchema,
            Options dynamicOptions,
            CatalogEnvironment catalogEnvironment) {
        FileStoreTable table =
                tableSchema.primaryKeys().isEmpty()
                        ? new AppendOnlyFileStoreTable(
                                fileIO, tablePath, tableSchema, catalogEnvironment)
                        : new PrimaryKeyFileStoreTable(
                                fileIO, tablePath, tableSchema, catalogEnvironment);
        return table.copy(dynamicOptions.toMap());
    }
}
