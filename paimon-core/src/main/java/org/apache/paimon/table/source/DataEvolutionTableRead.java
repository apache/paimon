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

import org.apache.paimon.CoreOptions;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.TableQueryAuthResult;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.globalindex.IndexQuerySplit;
import org.apache.paimon.globalindex.IndexedSplit;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.predicate.PredicateVisitor;
import org.apache.paimon.reader.EmptyRecordReader;
import org.apache.paimon.reader.ReadBatchSizer;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.SpecialFields;
import org.apache.paimon.table.source.splitread.SplitReadConfig;
import org.apache.paimon.table.source.splitread.SplitReadProvider;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.RangeHelper;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import static org.apache.paimon.format.blob.BlobFileFormat.isBlobFile;
import static org.apache.paimon.types.VectorType.isVectorStoreFile;
import static org.apache.paimon.utils.Preconditions.checkArgument;

/** A {@link TableRead} for data-evolution enabled append-only tables. */
public class DataEvolutionTableRead extends AppendTableRead {

    private final CoreOptions options;
    private final SchemaManager schemaManager;
    @Nullable private final CatalogContext catalogContext;
    @Nullable private final Supplier<InnerTableRead> readFactory;
    private final FileIO fileIO;

    public DataEvolutionTableRead(
            List<Function<SplitReadConfig, SplitReadProvider>> providerFactories,
            TableSchema schema,
            SchemaManager schemaManager,
            CoreOptions options,
            @Nullable CatalogContext catalogContext,
            @Nullable Supplier<InnerTableRead> readFactory,
            FileIO fileIO) {
        super(providerFactories, schema);
        this.options = options;
        this.schemaManager = schemaManager;
        this.catalogContext = catalogContext;
        this.readFactory = readFactory;
        this.fileIO = fileIO;
    }

    @Override
    public RecordReader<InternalRow> createReader(Split split) throws IOException {
        QueryAuthContext queryAuthContext = unwrapQueryAuthSplit(split);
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
        IndexedSplit indexedSplit = split.evaluate(fileIO);
        if (indexedSplit.rowRanges().isEmpty()) {
            return new EmptyRecordReader<>();
        }
        return createSelectedReader(indexedSplit, queryAuthContext, executeFilter);
    }

    private RecordReader<InternalRow> createSelectedReader(
            Split dataSplit, QueryAuthContext queryAuthContext, boolean filterOnRead)
            throws IOException {
        validateDeltaPolicyInputs(dataSplit, queryAuthContext.authResult(), filterOnRead);
        int[] blobViewFields =
                BlobViewTableReadSupport.blobViewFieldIndexes(currentReadType(), options);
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

    private void validateDeltaPolicyInputs(
            Split split, @Nullable TableQueryAuthResult authResult, boolean filterOnRead) {
        if (authResult == null) {
            return;
        }
        List<Range> rowRanges = null;
        if (split instanceof IndexedSplit) {
            IndexedSplit indexed = (IndexedSplit) split;
            rowRanges = Range.sortAndMergeOverlap(indexed.rowRanges(), true);
            split = indexed.dataSplit();
        }
        if (!(split instanceof DataSplit) || !((DataSplit) split).isStreaming()) {
            return;
        }
        List<DataFileMeta> files = ((DataSplit) split).dataFiles();
        RowType readType = currentReadType();
        RowType tableType = schema().logicalRowType();
        List<String> visibleFields = new ArrayList<>(readType.getFieldNames());
        if (filterOnRead) {
            visibleFields.addAll(PredicateVisitor.collectFieldNames(predicate()));
        }
        List<DataField> policyInputs =
                authResult.policyFields(visibleFields, predicate()).stream()
                        .filter(name -> !schema().partitionKeys().contains(name))
                        .filter(name -> !SpecialFields.ROW_TRACKING_FIELD_NAMES.contains(name))
                        .map(
                                name -> {
                                    DataField field = tableType.getField(name);
                                    checkArgument(
                                            !readType.containsField(name)
                                                    || readType.getField(name).id() == field.id(),
                                            "Query auth column '%s' has a different field identity in the read type.",
                                            name);
                                    return field;
                                })
                        .collect(Collectors.toList());
        if (policyInputs.isEmpty()) {
            return;
        }

        List<DataField> widenedRequiredInputs =
                policyInputs.stream()
                        .filter(field -> !field.type().isNullable())
                        .filter(field -> readType.containsField(field.id()))
                        .filter(field -> readType.getField(field.id()).type().isNullable())
                        .collect(Collectors.toList());
        if (widenedRequiredInputs.isEmpty()
                && files.stream().noneMatch(file -> isVectorStoreFile(file.fileName()))) {
            return;
        }

        // Vector-only deltas may omit any policy input. Other groups must still provide required
        // policy inputs that the query's output widened to nullable.
        RangeHelper<DataFileMeta> groups = new RangeHelper<>(DataFileMeta::nonNullRowIdRange);
        Map<Long, TableSchema> fileSchemas = new HashMap<>();
        for (List<DataFileMeta> group : groups.mergeOverlappingRanges(files)) {
            List<DataField> inputs =
                    group.stream().allMatch(file -> isVectorStoreFile(file.fileName()))
                            ? policyInputs
                            : widenedRequiredInputs;
            if (inputs.isEmpty()) {
                continue;
            }
            List<Range> groupRanges =
                    Range.sortAndMergeOverlap(
                            group.stream()
                                    .map(DataFileMeta::nonNullRowIdRange)
                                    .collect(Collectors.toList()),
                            true);
            List<Range> selected =
                    rowRanges == null ? groupRanges : Range.and(groupRanges, rowRanges);
            if (selected.isEmpty()) {
                continue;
            }

            Map<Integer, List<Range>> coverage = new HashMap<>();
            for (DataFileMeta file : group) {
                // Dedicated files carry explicit write columns.
                if (file.writeCols() == null
                        && (isBlobFile(file.fileName()) || isVectorStoreFile(file.fileName()))) {
                    continue;
                }
                TableSchema fileSchema =
                        fileSchemas.computeIfAbsent(file.schemaId(), schemaManager::schema);
                RowType written = fileSchema.dataFileSchema(file.writeCols()).logicalRowType();
                Range fileRange = file.nonNullRowIdRange();
                for (DataField input : inputs) {
                    if (written.containsField(input.id())) {
                        coverage.computeIfAbsent(input.id(), ignored -> new ArrayList<>())
                                .add(fileRange);
                    }
                }
            }
            for (DataField input : inputs) {
                List<Range> provided =
                        Range.sortAndMergeOverlap(
                                coverage.getOrDefault(input.id(), Collections.emptyList()), true);
                checkArgument(
                        Range.and(selected, provided).equals(selected),
                        "Query auth column '%s' is missing from the selected rows of a Data Evolution delta.",
                        input.name());
            }
        }
    }
}
