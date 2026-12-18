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
import org.apache.paimon.Snapshot;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.globalindex.DataEvolutionGlobalIndexScanner;
import org.apache.paimon.globalindex.DataEvolutionIndexSchema;
import org.apache.paimon.globalindex.GlobalIndexEvaluator;
import org.apache.paimon.globalindex.bitmap.BitmapGlobalIndexerFactory;
import org.apache.paimon.globalindex.fmindex.FMGlobalIndexerFactory;
import org.apache.paimon.globalindex.rtree.RTreeGlobalIndexerFactory;
import org.apache.paimon.index.GlobalIndexMeta;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.partition.PartitionPredicate;
import org.apache.paimon.predicate.ArrayContains;
import org.apache.paimon.predicate.ArrayContainsAll;
import org.apache.paimon.predicate.ArraysOverlap;
import org.apache.paimon.predicate.Between;
import org.apache.paimon.predicate.CompoundPredicate;
import org.apache.paimon.predicate.Contains;
import org.apache.paimon.predicate.EndsWith;
import org.apache.paimon.predicate.GeometryIntersectsTransform;
import org.apache.paimon.predicate.IsNotNull;
import org.apache.paimon.predicate.IsNull;
import org.apache.paimon.predicate.LeafFunction;
import org.apache.paimon.predicate.LeafPredicate;
import org.apache.paimon.predicate.Like;
import org.apache.paimon.predicate.NotBetween;
import org.apache.paimon.predicate.Or;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.predicate.PredicateVisitor;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.SpecialFields;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypeFamily;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.RoaringNavigableMap64;

import org.slf4j.Logger;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;

import static org.apache.paimon.predicate.PredicateVisitor.collectFieldIds;

/**
 * Evaluates a row predicate on the data for a given set of row ids and returns the ids that satisfy
 * it. Only the filter columns and the row id are read, so this is the exact counterpart of a scalar
 * global index lookup: a search can hand the result to its index as an include bitmap without
 * touching the index corpus.
 */
class FilteredRowIdReader {

    private final FileStoreTable table;
    @Nullable private final Snapshot planSnapshot;
    @Nullable private final PartitionPredicate partitionFilter;
    private final Predicate filter;

    FilteredRowIdReader(
            FileStoreTable table,
            @Nullable Snapshot planSnapshot,
            @Nullable PartitionPredicate partitionFilter,
            Predicate filter) {
        this.table = table;
        this.planSnapshot = planSnapshot;
        this.partitionFilter = partitionFilter;
        this.filter = filter;
    }

    /** Recover confirmed rows from an OR without treating unverified candidates as hits. */
    static RoaringNavigableMap64 exactOrMatches(
            DataEvolutionGlobalIndexScanner scanner,
            RowType rowType,
            Predicate filter,
            Set<IndexFileMeta> indexFiles,
            RoaringNavigableMap64 eligibleRows,
            DataEvolutionIndexSchema schema) {
        if (!containsOr(filter)) {
            return new RoaringNavigableMap64();
        }
        Function<Predicate, RoaringNavigableMap64> lookup =
                term ->
                        scanner.scanWithCoverage(term, eligibleRows)
                                .filter(e -> isExact(rowType, term, e, indexFiles, schema))
                                .map(e -> e.result().results())
                                .orElseGet(RoaringNavigableMap64::new);

        // A matching array predicate proves non-nullness for its own rows anywhere in
        // the filter. Resolve guards before combining branches so their order is irrelevant.
        Map<Predicate, RoaringNavigableMap64> cache = new HashMap<>();
        Map<String, Set<LeafPredicate>> arrays = new HashMap<>();
        collectArrayPredicates(filter, arrays);
        for (Set<LeafPredicate> leaves : arrays.values()) {
            if (leaves.stream().noneMatch(leaf -> leaf.function() instanceof IsNotNull)) {
                continue;
            }
            RoaringNavigableMap64 proven = new RoaringNavigableMap64();
            for (LeafPredicate leaf : leaves) {
                proven.or(cache.computeIfAbsent(leaf, lookup));
                if (leaf.function() instanceof IsNotNull) {
                    cache.put(leaf, proven);
                }
            }
        }
        RoaringNavigableMap64 matches =
                exactMatches(
                        filter,
                        term -> {
                            RoaringNavigableMap64 cached = cache.get(term);
                            return cached == null ? lookup.apply(term) : cached;
                        });
        matches.and(eligibleRows);
        return matches;
    }

    private static void collectArrayPredicates(
            Predicate predicate, Map<String, Set<LeafPredicate>> arrays) {
        if (predicate instanceof CompoundPredicate) {
            for (Predicate child : ((CompoundPredicate) predicate).children()) {
                collectArrayPredicates(child, arrays);
            }
        } else if (predicate instanceof LeafPredicate) {
            LeafPredicate leaf = (LeafPredicate) predicate;
            LeafFunction function = leaf.function();
            if (leaf.transform().outputType() instanceof ArrayType
                    && (function instanceof IsNotNull
                            || function instanceof ArrayContains
                            || function instanceof ArrayContainsAll
                            || function instanceof ArraysOverlap)) {
                leaf.fieldRefOptional()
                        .ifPresent(
                                ref ->
                                        arrays.computeIfAbsent(ref.name(), k -> new HashSet<>())
                                                .add(leaf));
            }
        }
    }

    private static boolean containsOr(Predicate predicate) {
        if (!(predicate instanceof CompoundPredicate)) {
            return false;
        }
        CompoundPredicate compound = (CompoundPredicate) predicate;
        return compound.function() instanceof Or
                || compound.children().stream().anyMatch(FilteredRowIdReader::containsOr);
    }

    private static RoaringNavigableMap64 exactMatches(
            Predicate predicate, Function<Predicate, RoaringNavigableMap64> lookup) {
        if (!(predicate instanceof CompoundPredicate)) {
            return lookup.apply(predicate);
        }
        CompoundPredicate compound = (CompoundPredicate) predicate;
        boolean union = compound.function() instanceof Or;
        List<Predicate> children =
                union ? PredicateBuilder.splitOr(predicate) : PredicateBuilder.splitAnd(predicate);
        if (!union) {
            // Keep range bounds and composite keys together, but consume array guards
            // separately so their proven rows also apply inside nested conjunctions.
            List<Predicate> terms = new ArrayList<>();
            List<Predicate> branches = new ArrayList<>();
            for (Predicate child : children) {
                boolean guard =
                        child instanceof LeafPredicate
                                && ((LeafPredicate) child).function() instanceof IsNotNull
                                && ((LeafPredicate) child).transform().outputType()
                                        instanceof ArrayType;
                (guard || child instanceof CompoundPredicate ? branches : terms).add(child);
            }
            if (branches.isEmpty()) {
                return lookup.apply(predicate);
            }
            // Pair bounds before lookup. A one-sided scan can exceed the bitmap budget
            // even when the bounded range fits. Never distribute OR over another OR.
            for (int i = 0; i < branches.size() && !terms.isEmpty(); i++) {
                Predicate branch = branches.get(i);
                if (!(branch instanceof CompoundPredicate)) {
                    continue;
                }
                List<Predicate> arms = PredicateBuilder.splitOr(branch);
                List<Predicate> bounds = new ArrayList<>();
                for (Predicate term : terms) {
                    if (GlobalIndexEvaluator.isRangeBound(term)
                            && arms.stream().anyMatch(arm -> complementaryBounds(term, arm))) {
                        bounds.add(term);
                    }
                }
                if (!bounds.isEmpty()) {
                    terms.removeAll(bounds);
                    Predicate constraint = PredicateBuilder.and(bounds);
                    arms.replaceAll(arm -> PredicateBuilder.and(constraint, arm));
                    branches.set(i, PredicateBuilder.or(arms));
                }
            }
            children = branches;
            if (!terms.isEmpty()) {
                children.add(0, PredicateBuilder.and(terms));
            }
        }
        RoaringNavigableMap64 result = new RoaringNavigableMap64();
        for (int i = 0; i < children.size(); i++) {
            // Keep expanded IN lists in one scan, including the evaluator's equality fallback.
            LeafPredicate in =
                    union
                            ? GlobalIndexEvaluator.sameColumnIn(compound.function(), children, i)
                            : null;
            RoaringNavigableMap64 rows;
            if (in != null) {
                int end = i + in.literals().size();
                rows = lookup.apply(PredicateBuilder.or(children.subList(i, end)));
                i = end - 1;
            } else {
                rows = exactMatches(children.get(i), lookup);
            }
            if (union || i == 0) {
                result.or(rows);
            } else {
                result.and(rows);
            }
            if (!union && result.isEmpty()) {
                break;
            }
        }
        return result;
    }

    private static boolean complementaryBounds(Predicate bound, Predicate other) {
        return GlobalIndexEvaluator.isRangeBound(other)
                && ((LeafPredicate) bound)
                        .fieldRefOptional()
                        .equals(((LeafPredicate) other).fieldRefOptional())
                && GlobalIndexEvaluator.isLowerBound((LeafPredicate) bound)
                        != GlobalIndexEvaluator.isLowerBound((LeafPredicate) other);
    }

    /**
     * Whether a scalar global index evaluation of {@code filter} is an exact match set. The global
     * index contract only promises candidates: {@link GlobalIndexEvaluator} drops a conjunct no
     * index can evaluate, and BTree answers {@code contains} / {@code endsWith} / {@code like} with
     * every non-null row. A search that ranks rows before the engine filters them must refine a
     * non-exact answer through {@link #matchingRowIds} first.
     */
    static boolean isExact(
            RowType rowType,
            Predicate filter,
            GlobalIndexEvaluator.Evaluation evaluation,
            Set<IndexFileMeta> indexFiles,
            DataEvolutionIndexSchema schema) {
        // A proven-empty AND branch needs no other fields to decide its enclosing OR.
        // Completeness accounts for that proof; contributing fields only describe index usage.
        // Geometry predicates may have been lowered to bounding boxes during index planning.
        if (!evaluation.allPredicatesEvaluated() || hasSpatialFilter(filter)) {
            return false;
        }
        RoaringNavigableMap64 matches = evaluation.result().results();
        Map<Integer, Set<String>> indexTypes = new HashMap<>();
        for (IndexFileMeta file : indexFiles) {
            GlobalIndexMeta meta = file.globalIndexMeta();
            // ES can evaluate an individual field of a multi-field index.
            if ((meta.extraFieldIds() == null
                            || meta.extraFieldIds().length == 0
                            || "es-index".equals(file.indexType()))
                    && (matches.contains(meta.rowRangeEnd())
                            || matches.intersects(meta.rowRangeStart(), meta.rowRangeEnd()))
                    && schema.isCompatible(file)) {
                for (int fieldId : meta.getIndexedFieldIds()) {
                    indexTypes
                            .computeIfAbsent(fieldId, id -> new HashSet<>())
                            .add(file.indexType());
                }
            }
        }
        return evaluation.evaluatedPredicates().stream()
                .noneMatch(predicate -> hasCandidateOnlyLeaf(predicate, rowType, indexTypes));
    }

    static boolean shouldRefine(
            FileStoreTable table, Predicate predicate, Collection<IndexFileMeta> files) {
        return table.coreOptions().globalIndexFilterRefineFromData()
                || hasSpatialFilter(predicate)
                || hasEsArrayNullCheck(predicate, table.rowType(), files);
    }

    // Core cannot tell which ES shards stored array presence. Verify their null checks
    // against the data so valid matches survive even when optional refinement is disabled.
    private static boolean hasEsArrayNullCheck(
            Predicate predicate, RowType type, Collection<IndexFileMeta> files) {
        if (predicate instanceof CompoundPredicate) {
            return ((CompoundPredicate) predicate)
                    .children().stream().anyMatch(child -> hasEsArrayNullCheck(child, type, files));
        }
        if (!(predicate instanceof LeafPredicate) || !isArrayNullCheck((LeafPredicate) predicate)) {
            return false;
        }
        Set<Integer> ids = collectFieldIds(type, predicate);
        return files.stream()
                .anyMatch(
                        file ->
                                "es-index".equals(file.indexType())
                                        && !Collections.disjoint(
                                                file.globalIndexMeta().getIndexedFieldIds(), ids));
    }

    private static boolean isArrayNullCheck(LeafPredicate leaf) {
        return (leaf.function() instanceof IsNull || leaf.function() instanceof IsNotNull)
                && leaf.transform().outputType() instanceof ArrayType;
    }

    private static boolean hasSpatialFilter(Predicate predicate) {
        if (predicate instanceof CompoundPredicate) {
            return ((CompoundPredicate) predicate)
                    .children().stream().anyMatch(FilteredRowIdReader::hasSpatialFilter);
        }
        return predicate instanceof LeafPredicate
                && ((LeafPredicate) predicate).transform() instanceof GeometryIntersectsTransform;
    }

    private static boolean hasCandidateOnlyLeaf(
            Predicate predicate, RowType rowType, Map<Integer, Set<String>> indexTypes) {
        if (predicate instanceof CompoundPredicate) {
            for (Predicate child : ((CompoundPredicate) predicate).children()) {
                if (hasCandidateOnlyLeaf(child, rowType, indexTypes)) {
                    return true;
                }
            }
            return false;
        }
        if (predicate instanceof LeafPredicate) {
            LeafPredicate leaf = (LeafPredicate) predicate;
            LeafFunction function = leaf.function();
            if (function instanceof Contains
                    || function instanceof EndsWith
                    || function instanceof Like) {
                // Readers on the same field are unioned. One lossy reader makes the union lossy.
                Set<String> types =
                        leaf.fieldRefOptional()
                                .map(ref -> indexTypes.get(rowType.getField(ref.name()).id()))
                                .orElse(Collections.emptySet());
                return types.isEmpty()
                        || !types.stream().allMatch(type -> isExactStringMatch(type, function));
            }
            // A bbox on this field may have supplied candidates for a sibling geometry comparison.
            if (leaf.transform() instanceof GeometryIntersectsTransform) {
                return true;
            }
            for (int id : collectFieldIds(rowType, leaf)) {
                Set<String> types = indexTypes.getOrDefault(id, Collections.emptySet());
                if (types.contains("es-index") && isEsCandidateOnly(leaf)) {
                    return true;
                }
                if (types.contains(RTreeGlobalIndexerFactory.IDENTIFIER)
                        && !RTreeGlobalIndexerFactory.canEvaluate(
                                Collections.singletonList(rowType.getField(id)), leaf)) {
                    return true;
                }
            }
        }
        return false;
    }

    // ES retains the whole shard for unsupported comparisons. Existence checks
    // do not depend on the millisecond precision of the indexed timestamp.
    private static boolean isEsCandidateOnly(LeafPredicate leaf) {
        DataType type = leaf.transform().outputType();
        LeafFunction function = leaf.function();
        if (isArrayNullCheck(leaf)) {
            return true;
        }
        if (type.is(DataTypeFamily.TIMESTAMP)) {
            return DataTypes.getPrecision(type).getAsInt() > 3
                    && !(function instanceof IsNull)
                    && !(function instanceof IsNotNull);
        }
        return type.is(DataTypeFamily.CHARACTER_STRING)
                && (GlobalIndexEvaluator.isRangeBound(leaf)
                        || function instanceof Between
                        || function instanceof NotBetween);
    }

    private static boolean isExactStringMatch(String type, LeafFunction function) {
        return BitmapGlobalIndexerFactory.IDENTIFIER.equals(type)
                || (FMGlobalIndexerFactory.IDENTIFIER.equals(type) && function instanceof Contains);
    }

    /** Logs that a candidate-only index answer was dropped because refinement is disabled. */
    static void warnCandidatesExcluded(Logger log, FileStoreTable table, Predicate filter) {
        log.warn(
                "The scalar global index can only answer the row filter {} on table {} with "
                        + "candidates, and {} is false, so those rows are excluded from the "
                        + "search; the result may hold fewer rows than requested. Set the option "
                        + "to true to verify the candidates against the data, or build an index "
                        + "that answers the predicate exactly.",
                filter,
                table.name(),
                CoreOptions.GLOBAL_INDEX_FILTER_REFINE_FROM_DATA.key());
    }

    /** The subset of {@code rows} whose data satisfies the filter. */
    RoaringNavigableMap64 matchingRowIds(RoaringNavigableMap64 rows) {
        return matchingRowIds(rows, null);
    }

    RoaringNavigableMap64 matchingRowIds(
            RoaringNavigableMap64 rows, @Nullable List<Split> candidateSplits) {
        RoaringNavigableMap64 matching = new RoaringNavigableMap64();
        if (rows.isEmpty()) {
            return matching;
        }
        RowType readType = readType();
        int rowIdIndex = readType.getFieldIndex(SpecialFields.ROW_ID.name());
        FileStoreTable readTable = candidateSplits == null ? readTable() : table;

        if (candidateSplits == null) {
            List<Range> rowRanges = Range.sortAndMergeOverlap(rows.toRangeList(), true);
            candidateSplits =
                    readBuilder(readTable, readType, false)
                            .withRowRanges(rowRanges)
                            .newScan()
                            .plan()
                            .splits();
        }
        try (RecordReader<InternalRow> reader =
                readBuilder(readTable, readType, true)
                        .newRead()
                        .executeFilter()
                        .createReader(candidateSplits)) {
            reader.forEachRemaining(
                    row -> {
                        long rowId = row.getLong(rowIdIndex);
                        if (rows.contains(rowId)) {
                            matching.add(rowId);
                        }
                    });
        } catch (IOException e) {
            throw new RuntimeException("Failed to evaluate the row filter on table data.", e);
        }
        return matching;
    }

    RowType readType() {
        RowType tableRowType = table.rowType();
        Set<String> filterFields = PredicateVisitor.collectFieldNames(filter);
        List<String> readFields = new ArrayList<>();
        for (String field : tableRowType.getFieldNames()) {
            if (filterFields.contains(field)) {
                readFields.add(field);
            }
        }
        return SpecialFields.rowTypeWithRowId(tableRowType.project(readFields));
    }

    private ReadBuilder readBuilder(
            FileStoreTable readTable, RowType readType, boolean withFilter) {
        ReadBuilder readBuilder = readTable.newReadBuilder().withReadType(readType);
        if (partitionFilter != null) {
            readBuilder.withPartitionFilter(partitionFilter);
        }
        if (withFilter) {
            readBuilder.withFilter(filter);
        }
        return readBuilder;
    }

    private FileStoreTable readTable() {
        if (planSnapshot == null) {
            return table;
        }
        Map<String, String> pinOptions = new HashMap<>();
        pinOptions.put(
                CoreOptions.SCAN_MODE.key(), CoreOptions.StartupMode.FROM_SNAPSHOT.toString());
        pinOptions.put(CoreOptions.SCAN_SNAPSHOT_ID.key(), String.valueOf(planSnapshot.id()));
        pinOptions.put(CoreOptions.SCAN_VERSION.key(), null);
        pinOptions.put(CoreOptions.SCAN_TAG_NAME.key(), null);
        pinOptions.put(CoreOptions.SCAN_WATERMARK.key(), null);
        pinOptions.put(CoreOptions.SCAN_TIMESTAMP.key(), null);
        pinOptions.put(CoreOptions.SCAN_TIMESTAMP_MILLIS.key(), null);
        return table.copyWithoutTimeTravel(pinOptions);
    }
}
