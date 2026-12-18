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

import org.apache.paimon.AppendOnlyFileStore;
import org.apache.paimon.CoreOptions;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.fileindex.FileIndexOptions;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.globalindex.DataEvolutionBatchScan;
import org.apache.paimon.operation.AppendOnlyFileStoreScan;
import org.apache.paimon.operation.BaseAppendFileStoreWrite;
import org.apache.paimon.operation.FileStoreScan;
import org.apache.paimon.options.Options;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.query.LocalTableQuery;
import org.apache.paimon.table.sink.TableWriteImpl;
import org.apache.paimon.table.source.AppendBatchTableScan;
import org.apache.paimon.table.source.AppendOnlySplitGenerator;
import org.apache.paimon.table.source.AppendTableRead;
import org.apache.paimon.table.source.DataEvolutionSplitGenerator;
import org.apache.paimon.table.source.DataEvolutionTableRead;
import org.apache.paimon.table.source.DataTableScan;
import org.apache.paimon.table.source.InnerTableRead;
import org.apache.paimon.table.source.SplitGenerator;
import org.apache.paimon.table.source.splitread.AppendTableRawFileSplitReadProvider;
import org.apache.paimon.table.source.splitread.DataEvolutionSplitReadProvider;
import org.apache.paimon.table.source.splitread.SplitReadConfig;
import org.apache.paimon.table.source.splitread.SplitReadProvider;
import org.apache.paimon.utils.Preconditions;
import org.apache.paimon.utils.RowKindFilter;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.function.BiConsumer;
import java.util.function.Function;

import static org.apache.paimon.predicate.PredicateBuilder.andNullable;
import static org.apache.paimon.predicate.PredicateBuilder.excludePredicateReferencingFields;
import static org.apache.paimon.predicate.PredicateBuilder.splitAnd;
import static org.apache.paimon.table.SpecialFields.ROW_TRACKING_FIELD_NAMES;

/** {@link FileStoreTable} for append table. */
public class AppendOnlyFileStoreTable extends AbstractFileStoreTable {

    private static final long serialVersionUID = 1L;

    AppendOnlyFileStoreTable(FileIO fileIO, Path path, TableSchema tableSchema) {
        this(fileIO, path, tableSchema, CatalogEnvironment.empty());
    }

    public AppendOnlyFileStoreTable(
            FileIO fileIO,
            Path path,
            TableSchema tableSchema,
            CatalogEnvironment catalogEnvironment) {
        super(fileIO, path, tableSchema, catalogEnvironment);
    }

    @Override
    public AppendOnlyFileStore store() {
        return (AppendOnlyFileStore) runtimeStore();
    }

    @Override
    protected AppendOnlyFileStore createStore(TableSchema runtimeSchema) {
        return new AppendOnlyFileStore(
                fileIO,
                schemaManager(),
                runtimeSchema,
                coreOptions(),
                runtimeSchema.logicalPartitionType(),
                runtimeSchema.logicalBucketKeyType(),
                runtimeSchema.logicalRowType().notNull(),
                identifier(),
                catalogEnvironment);
    }

    @Override
    protected SplitGenerator splitGenerator() {
        CoreOptions options = store().options();
        long targetSplitSize = options.splitTargetSize();
        long openFileCost = options.splitOpenFileCost();
        boolean blobFileSizeCountInSplitting = options.blobSplitByFileSize();
        return coreOptions().dataEvolutionEnabled()
                ? new DataEvolutionSplitGenerator(
                        targetSplitSize, openFileCost, blobFileSizeCountInSplitting)
                : new AppendOnlySplitGenerator(targetSplitSize, openFileCost, bucketMode());
    }

    @Override
    public boolean supportStreamingReadOverwrite() {
        return new CoreOptions(tableSchema.options()).streamingReadAppendOverwrite();
    }

    @Override
    protected BiConsumer<FileStoreScan, Predicate> nonPartitionFilterConsumer() {
        if (!coreOptions().rowTrackingEnabled() || coreOptions().dataEvolutionEnabled()) {
            return (scan, predicate) -> ((AppendOnlyFileStoreScan) scan).withFilter(predicate);
        }
        // File stats have no row ids and sequence numbers, leave filters on them to the reader.
        return (scan, predicate) ->
                ((AppendOnlyFileStoreScan) scan)
                        .withFilter(
                                andNullable(
                                        excludePredicateReferencingFields(
                                                splitAnd(predicate), ROW_TRACKING_FIELD_NAMES)));
    }

    @Override
    public InnerTableRead newRead() {
        List<Function<SplitReadConfig, SplitReadProvider>> providerFactories = new ArrayList<>();
        if (coreOptions().dataEvolutionEnabled()) {
            // add data evolution first
            providerFactories.add(
                    config ->
                            new DataEvolutionSplitReadProvider(
                                    () -> store().newDataEvolutionRead(), config));
        } else {
            providerFactories.add(
                    config ->
                            new AppendTableRawFileSplitReadProvider(
                                    () -> store().newRead(), config));
        }
        return coreOptions().dataEvolutionEnabled()
                ? new DataEvolutionTableRead(
                        providerFactories,
                        this,
                        this::comparisonTable,
                        catalogEnvironment.dependencyReadContext(),
                        () -> new AppendTableRead(providerFactories, schema()))
                : new AppendTableRead(providerFactories, schema());
    }

    /** Reuse runtime read options with the column storage declarations of a historical schema. */
    private FileStoreTable comparisonTable(long schemaId) {
        if (schema().id() == schemaId) {
            return this;
        }
        TableSchema historical = schemaManager().schema(schemaId);
        Map<String, String> merged =
                excludeCurrentSchemaFieldOptions(
                        historical, Options.fromMap(options()), Collections.emptySet());
        // File index declarations and per-column settings follow the historical schema.
        // Runtime switches such as file-index.read.enabled still apply.
        java.util.function.Predicate<String> fieldOption =
                key ->
                        key.startsWith(CoreOptions.FIELDS_PREFIX + ".")
                                || (key.startsWith(FileIndexOptions.FILE_INDEX + ".")
                                        && (key.endsWith("." + FileIndexOptions.COLUMNS)
                                                || key.split("\\.").length == 4));
        merged.keySet().removeIf(fieldOption);
        historical
                .options()
                .forEach(
                        (key, value) -> {
                            if (fieldOption.test(key)) {
                                merged.put(key, value);
                            }
                        });
        return copy(historical.copy(merged));
    }

    @Override
    public DataTableScan newScan() {
        return newScan(FileStoreTable::newSnapshotReader);
    }

    @Override
    public DataTableScan newScan(SnapshotReaderFactory snapshotReaderFactory) {
        CoreOptions options = coreOptions();
        AppendBatchTableScan scan =
                new AppendBatchTableScan(
                        schema(),
                        schemaManager(),
                        options,
                        snapshotReaderFactory.create(this),
                        catalogEnvironment.tableQueryAuth(options));
        return options.dataEvolutionEnabled() ? new DataEvolutionBatchScan(this, scan) : scan;
    }

    @Override
    public TableWriteImpl<InternalRow> newWrite(String commitUser) {
        return newWrite(commitUser, null);
    }

    @Override
    public TableWriteImpl<InternalRow> newWrite(String commitUser, @Nullable Integer writeId) {
        BaseAppendFileStoreWrite writer = store().newWrite(commitUser, writeId);
        return new TableWriteImpl<>(
                rowType(),
                writer,
                this::createRowKeyExtractor,
                (record, rowKind) -> {
                    Preconditions.checkState(
                            rowKind.isAdd(),
                            "Append only writer can not accept row with RowKind %s",
                            rowKind);
                    return record.row();
                },
                rowKindGenerator(),
                RowKindFilter.of(coreOptions()));
    }

    @Override
    public LocalTableQuery newLocalTableQuery() {
        throw new UnsupportedOperationException();
    }
}
