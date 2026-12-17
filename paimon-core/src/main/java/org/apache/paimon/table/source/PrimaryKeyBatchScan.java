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

import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.TableQueryAuthResult;
import org.apache.paimon.globalindex.GlobalIndexCache;
import org.apache.paimon.globalindex.GlobalIndexResult;
import org.apache.paimon.index.GlobalIndexMeta;
import org.apache.paimon.index.IndexFileHandler;
import org.apache.paimon.index.pk.PrimaryKeyIndexDefinition;
import org.apache.paimon.index.pk.PrimaryKeyIndexDefinitions;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.manifest.IndexManifestEntry;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateProjectionConverter;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.snapshot.SnapshotReader;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.Pair;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;

/** Batch scan for primary-key tables and indexes. */
public class PrimaryKeyBatchScan extends AbstractBatchTableScan {

    private final RowType rowType;
    private final List<PrimaryKeyIndexDefinition> definitions;
    private final Set<Integer> definitionFieldIds;
    private final PredicateProjectionConverter indexPredicateExtractor;
    private final @Nullable PrimaryKeySortedIndexScan.ReaderFactory readerFactory;
    // non-null when rows are bucketed by one key column, the same case BucketSelector prunes
    private final @Nullable RowType routableBucketKeyType;
    private final @Nullable GlobalIndexCache globalIndexCache;

    @Nullable private Predicate filter;
    @Nullable private GlobalIndexSplitResult globalIndexSplitResult;

    public PrimaryKeyBatchScan(
            FileStoreTable table,
            SnapshotReader snapshotReader,
            TableQueryAuth queryAuth,
            @Nullable PrimaryKeySortedIndexScan.ReaderFactory readerFactory) {
        super(
                table.schema(),
                table.schemaManager(),
                table.coreOptions(),
                snapshotReader,
                queryAuth);
        this.rowType = table.schema().logicalRowType();
        List<PrimaryKeyIndexDefinition> definitions = new ArrayList<>();
        Set<Integer> definitionFieldIds = new HashSet<>();
        for (PrimaryKeyIndexDefinition definition :
                PrimaryKeyIndexDefinitions.create(table.schema()).definitions()) {
            if (definition.family().isScalar()) {
                definitions.add(definition);
                definitionFieldIds.add(definition.fieldId());
            }
        }
        this.definitions = Collections.unmodifiableList(definitions);
        this.definitionFieldIds = Collections.unmodifiableSet(definitionFieldIds);
        int[] indexFieldMapping = new int[rowType.getFieldCount()];
        Arrays.fill(indexFieldMapping, -1);
        for (int i = 0; i < rowType.getFieldCount(); i++) {
            DataField field = rowType.getFields().get(i);
            if (definitionFieldIds.contains(field.id())) {
                indexFieldMapping[i] = i;
            }
        }
        this.indexPredicateExtractor = PredicateProjectionConverter.fromMapping(indexFieldMapping);
        this.readerFactory = readerFactory;
        BucketMode bucketMode = table.bucketMode();
        RowType bucketKeyType = table.schema().logicalBucketKeyType();
        this.routableBucketKeyType =
                (bucketMode == BucketMode.HASH_FIXED || bucketMode == BucketMode.POSTPONE_MODE)
                                && bucketKeyType.getFieldCount() == 1
                        ? bucketKeyType
                        : null;
        this.globalIndexCache = table.globalIndexCache();
    }

    @Override
    public PrimaryKeyBatchScan withFilter(Predicate predicate) {
        this.filter = predicate;
        super.withFilter(predicate);
        return this;
    }

    @Override
    public PrimaryKeyBatchScan withGlobalIndexResult(GlobalIndexResult globalIndexResult) {
        if (globalIndexResult == null) {
            return this;
        }
        if (!(globalIndexResult instanceof GlobalIndexSplitResult)) {
            throw new IllegalArgumentException(
                    "PrimaryKeyBatchScan requires a GlobalIndexSplitResult, but found "
                            + globalIndexResult.getClass().getName());
        }
        this.globalIndexSplitResult = (GlobalIndexSplitResult) globalIndexResult;
        return this;
    }

    @Override
    @Nullable
    protected Plan preProcessPlan() {
        if (globalIndexSplitResult == null) {
            return null;
        }
        if (options().queryAuthEnabled()) {
            // the splits were selected from raw index values, which a mask may invalidate;
            // plan normally instead, as the index evaluation below already does
            return null;
        }
        if (globalIndexSplitResult.snapshotId() > 0) {
            maybeCreateReadProtectionTag(globalIndexSplitResult.snapshotId());
        }
        List<Split> splits = new ArrayList<>(globalIndexSplitResult.splits());
        return new PlanImpl(null, globalIndexSplitResult.snapshotId(), null, splits);
    }

    @Override
    protected Plan postProcessPlan(Plan dataPlan) {
        if (globalIndexSplitResult != null || !(dataPlan instanceof SnapshotReader.Plan)) {
            return dataPlan;
        }
        SnapshotReader.Plan snapshotPlan = (SnapshotReader.Plan) dataPlan;
        Snapshot snapshot = snapshotPlan.snapshot();
        if (!options().globalIndexEnabled()
                || definitions.isEmpty()
                || snapshot == null
                || snapshotPlan.splits().isEmpty()) {
            return dataPlan;
        }
        // the index is built over raw values, so a conjunct on a masked column must not reach it
        Predicate indexCandidate =
                filter == null || authMaskedFields.isEmpty()
                        ? filter
                        : TableQueryAuthResult.excludeFields(filter, authMaskedFields);
        if (indexCandidate == null) {
            return dataPlan;
        }

        List<DataSplit> dataSplits = new ArrayList<>();
        for (Split split : snapshotPlan.splits()) {
            if (!(split instanceof DataSplit) || ((DataSplit) split).isStreaming()) {
                return dataPlan;
            }
            dataSplits.add((DataSplit) split);
        }

        Function<DataSplit, Predicate> predicateForSplit;
        List<DataSplit> indexSplits = dataSplits;
        List<Split> unindexedSplits = new ArrayList<>();
        if (routableBucketKeyType == null) {
            Predicate indexFilter = indexCandidate.visit(indexPredicateExtractor).orElse(null);
            if (indexFilter == null) {
                return dataPlan;
            }
            predicateForSplit = ignored -> indexFilter;
        } else {
            PrimaryKeySortedIndexBucketRouter bucketRouter =
                    new PrimaryKeySortedIndexBucketRouter(
                            options(), rowType, routableBucketKeyType);
            Predicate unroutedIndexFilter =
                    indexCandidate.visit(indexPredicateExtractor).orElse(null);
            Map<Pair<Integer, Integer>, Optional<Predicate>> bucketPredicates = new HashMap<>();
            boolean hasIndexedPredicate = false;
            boolean hasAlwaysFalse = false;
            for (DataSplit split : dataSplits) {
                Predicate splitPredicate =
                        resolveBucketPredicate(
                                split,
                                indexCandidate,
                                unroutedIndexFilter,
                                bucketRouter,
                                bucketPredicates);
                if (PrimaryKeySortedIndexBucketRouter.isAlwaysFalse(splitPredicate)) {
                    hasAlwaysFalse = true;
                } else if (splitPredicate != null) {
                    hasIndexedPredicate = true;
                }
            }
            if (!hasIndexedPredicate) {
                if (!hasAlwaysFalse) {
                    return dataPlan;
                }
                List<Split> surviving = new ArrayList<>();
                for (DataSplit split : dataSplits) {
                    Predicate splitPredicate =
                            resolveBucketPredicate(
                                    split,
                                    indexCandidate,
                                    unroutedIndexFilter,
                                    bucketRouter,
                                    bucketPredicates);
                    if (!split.rawConvertible()
                            || !PrimaryKeySortedIndexBucketRouter.isAlwaysFalse(splitPredicate)) {
                        surviving.add(split);
                    }
                }
                return new PlanImpl(snapshotPlan.watermark(), snapshot.id(), snapshot, surviving);
            }
            predicateForSplit =
                    split ->
                            resolveBucketPredicate(
                                    split,
                                    indexCandidate,
                                    unroutedIndexFilter,
                                    bucketRouter,
                                    bucketPredicates);
            // a bucket no index can serve is scanned whole: keep its split as planned, so it
            // keeps its file packing and raw read path instead of becoming single-file splits
            indexSplits = new ArrayList<>();
            for (DataSplit split : dataSplits) {
                if (predicateForSplit.apply(split) == null) {
                    unindexedSplits.add(split);
                } else {
                    indexSplits.add(split);
                }
            }
        }

        IndexFileHandler indexFileHandler = snapshotReader.indexFileHandler();
        if (indexFileHandler == null) {
            return dataPlan;
        }
        List<IndexManifestEntry> indexEntries =
                indexFileHandler.scan(
                        snapshot,
                        entry -> {
                            GlobalIndexMeta meta = entry.indexFile().globalIndexMeta();
                            return entry.kind() == FileKind.ADD
                                    && meta != null
                                    && meta.sourceMeta() != null
                                    && definitionFieldIds.contains(meta.indexFieldId());
                        });
        PrimaryKeySortedIndexScan.Plan indexPlan =
                PrimaryKeySortedIndexScan.plan(
                        snapshot.id(), indexSplits, definitions, indexEntries);
        PrimaryKeySortedIndexScan.ReaderFactory factory =
                readerFactory == null
                        ? PrimaryKeySortedIndexScan.readerFactory(
                                snapshotReader.snapshotManager().fileIO(),
                                snapshotReader.pathFactory(),
                                rowType,
                                options().toConfiguration(),
                                globalIndexCache)
                        : readerFactory;
        PrimaryKeySortedIndexScan.EvaluatedPlan evaluated =
                PrimaryKeySortedIndexScan.evaluate(
                        indexPlan, rowType, predicateForSplit, definitions, factory);
        PrimaryKeySortedIndexResult result = new PrimaryKeySortedIndexResult(evaluated);
        List<Split> splits = new ArrayList<>(unindexedSplits);
        splits.addAll(result.splits());
        return new PlanImpl(snapshotPlan.watermark(), snapshot.id(), snapshot, splits);
    }

    @Nullable
    private Predicate resolveBucketPredicate(
            DataSplit split,
            Predicate indexCandidate,
            @Nullable Predicate unroutedIndexFilter,
            PrimaryKeySortedIndexBucketRouter bucketRouter,
            Map<Pair<Integer, Integer>, Optional<Predicate>> bucketPredicates) {
        Integer totalBuckets = split.totalBuckets();
        int bucket = split.bucket();
        if (bucket < 0 || totalBuckets == null || totalBuckets <= 0) {
            return unroutedIndexFilter;
        }
        return bucketPredicates
                .computeIfAbsent(
                        Pair.of(bucket, totalBuckets),
                        key -> {
                            Predicate routed =
                                    bucketRouter.route(
                                            indexCandidate, key.getLeft(), key.getRight());
                            return PrimaryKeySortedIndexBucketRouter.isAlwaysFalse(routed)
                                    ? Optional.of(routed)
                                    : routed.visit(indexPredicateExtractor);
                        })
                .orElse(null);
    }
}
