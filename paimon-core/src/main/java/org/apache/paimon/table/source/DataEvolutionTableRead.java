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

package org.apache.paimon.table.source;

import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.globalindex.IndexQuerySplit;
import org.apache.paimon.globalindex.IndexedSplit;
import org.apache.paimon.reader.EmptyRecordReader;
import org.apache.paimon.reader.ReadBatchSizer;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.splitread.SplitReadConfig;
import org.apache.paimon.table.source.splitread.SplitReadProvider;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.List;
import java.util.function.Function;
import java.util.function.LongFunction;
import java.util.function.Supplier;

/** A {@link TableRead} for data-evolution enabled append-only tables. */
public class DataEvolutionTableRead extends AppendTableRead {

    private final FileStoreTable table;
    private final LongFunction<FileStoreTable> comparisonTable;
    @Nullable private final CatalogContext catalogContext;
    @Nullable private final Supplier<InnerTableRead> readFactory;

    public DataEvolutionTableRead(
            List<Function<SplitReadConfig, SplitReadProvider>> providerFactories,
            FileStoreTable table,
            LongFunction<FileStoreTable> comparisonTable,
            @Nullable CatalogContext catalogContext,
            @Nullable Supplier<InnerTableRead> readFactory) {
        super(providerFactories, table.schema());
        this.table = table;
        this.comparisonTable = comparisonTable;
        this.catalogContext = catalogContext;
        this.readFactory = readFactory;
    }

    @Override
    public RecordReader<InternalRow> createReader(Split split) throws IOException {
        QueryAuthContext queryAuthContext = unwrapQueryAuthSplit(split);
        if (queryAuthContext.split() instanceof RowDiffSplit) {
            RowDiffSplit diff = (RowDiffSplit) queryAuthContext.split();
            IndexedSplit selected =
                    diff.refine(
                            table,
                            comparisonTable,
                            queryAuthContext.authResult(),
                            readBatchSizer());
            return selected.rowRanges().isEmpty()
                    ? new EmptyRecordReader<>()
                    : createSelectedReader(selected, queryAuthContext, executeFilter);
        }
        if (queryAuthContext.split() instanceof IndexQuerySplit) {
            return createIndexQueryReader(
                    (IndexQuerySplit) queryAuthContext.split(), queryAuthContext);
        }
        return createSelectedReader(queryAuthContext.split(), queryAuthContext, executeFilter);
    }

    private RecordReader<InternalRow> createIndexQueryReader(
            IndexQuerySplit split, QueryAuthContext queryAuthContext) throws IOException {
        // A full-scan fallback can change the output sequence used by Flink's recordsToSkip,
        // especially when an index is stale. Fail if a planned index file is unavailable.
        IndexedSplit indexedSplit = split.evaluate(table.fileIO());
        if (indexedSplit.rowRanges().isEmpty()) {
            return new EmptyRecordReader<>();
        }
        return createSelectedReader(indexedSplit, queryAuthContext, executeFilter);
    }

    private RecordReader<InternalRow> createSelectedReader(
            Split dataSplit, QueryAuthContext queryAuthContext, boolean filterOnRead)
            throws IOException {
        int[] blobViewFields =
                BlobViewTableReadSupport.blobViewFieldIndexes(
                        currentReadType(), table.coreOptions());
        ReadBatchSizer sizer = readBatchSizer();
        if (catalogContext != null && blobViewFields.length > 0) {
            if (readFactory == null) {
                throw new IllegalStateException(
                        "Cannot read blob-view-field fields without a readFactory.");
            }
            return BlobViewTableReadSupport.createBlobViewReader(
                    catalogContext,
                    dataSplit,
                    queryAuthContext.authResult(),
                    blobViewFields,
                    currentReadType(),
                    predicate(),
                    topN,
                    limit,
                    filterOnRead,
                    () -> createDataReader(dataSplit, queryAuthContext.authResult(), filterOnRead),
                    () -> {
                        InnerTableRead prescanRead = readFactory.get();
                        if (sizer != null) {
                            // Blob-view prescan is a separate physical read under the same budget.
                            prescanRead.withReadBatchSizer(sizer);
                        }
                        if (filterOnRead) {
                            prescanRead.executeFilter();
                        }
                        return prescanRead;
                    });
        }
        return createDataReader(dataSplit, queryAuthContext.authResult(), filterOnRead);
    }
}
