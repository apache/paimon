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
import org.apache.paimon.annotation.VisibleForTesting;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.globalindex.DataEvolutionGlobalIndexScanner;
import org.apache.paimon.globalindex.DataEvolutionIndexSchema;
import org.apache.paimon.globalindex.GlobalIndexEvaluator;
import org.apache.paimon.globalindex.GlobalIndexReadThreadPool;
import org.apache.paimon.globalindex.bitmap.BitmapGlobalIndexerFactory;
import org.apache.paimon.globalindex.btree.BTreeGlobalIndexerFactory;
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
import org.apache.paimon.predicate.GreaterOrEqual;
import org.apache.paimon.predicate.IsNotNull;
import org.apache.paimon.predicate.LeafFunction;
import org.apache.paimon.predicate.LeafPredicate;
import org.apache.paimon.predicate.LessOrEqual;
import org.apache.paimon.predicate.Like;
import org.apache.paimon.predicate.Or;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.predicate.PredicateVisitor;
import org.apache.paimon.predicate.TextMatch;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.SpecialFields;
import org.apache.paimon.table.source.snapshot.TimeTravelUtil;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.RoaringNavigableMap64;

import org.slf4j.Logger;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

import static org.apache.paimon.CoreOptions.GLOBAL_INDEX_THREAD_NUM;
import static org.apache.paimon.predicate.PredicateVisitor.collectFieldIds;
import static org.apache.paimon.utils.Preconditions.checkArgument;

/**
 * Evaluates a row predicate on the data for a given set of row ids and returns the ids that satisfy
 * it. Only the filter columns and the row id are read, so this is the exact counterpart of a scalar
 * global index lookup: a search can hand the result to its index as an include bitmap without
 * touching the index corpus.
 */
class FilteredRowIdReader {

    // Keep each temporary exclusion mask bounded to at most 256 Roaring containers (~16 KB).
    private static final long MAX_EXCLUSION_WINDOW = 1L << 24;
    private static final long WORKER_START_WAIT_MILLIS = 100L;
    private static final long WORKER_CANCEL_DRAIN_MILLIS = 1_000L;
    private static final int WORKER_PENDING = 0;
    private static final int WORKER_RUNNING = 1;
    private static final int WORKER_DONE = 2;
    private static final int WORKER_CANCELLED = 3;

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

    /** Keep exact ranges and recover independent OR matches when refinement is disabled. */
    static RoaringNavigableMap64 exactMatches(
            DataEvolutionGlobalIndexScanner scanner,
            RowType rowType,
            Predicate filter,
            GlobalIndexEvaluator.Evaluation evaluation,
            Set<IndexFileMeta> indexFiles,
            RoaringNavigableMap64 eligibleRows,
            DataEvolutionIndexSchema schema) {
        if (containsOr(filter)) {
            return exactOrMatches(scanner, rowType, filter, indexFiles, eligibleRows, schema);
        }
        Set<Integer> esFields = esIndexedFields(indexFiles, schema);
        if (usesEsIndex(
                rowType, filter, esFields, sortedRangeFields(indexFiles, schema, esFields))) {
            return new RoaringNavigableMap64();
        }
        return RoaringNavigableMap64.and(
                exactResultRows(rowType, filter, evaluation, indexFiles, schema), eligibleRows);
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
        Set<Integer> esFields = esIndexedFields(indexFiles, schema);
        Set<Integer> sortedRangeFields = sortedRangeFields(indexFiles, schema, esFields);
        Function<Predicate, RoaringNavigableMap64> lookup =
                term -> {
                    if (usesEsIndex(rowType, term, esFields, sortedRangeFields)) {
                        return new RoaringNavigableMap64();
                    }
                    return scanner.scanWithCoverage(term, eligibleRows)
                            .map(e -> exactResultRows(rowType, term, e, indexFiles, schema))
                            .orElseGet(RoaringNavigableMap64::new);
                };

        // A matching array predicate proves non-nullness for its own rows anywhere in
        // the filter. Resolve guards before combining branches so their order is irrelevant.
        Map<Predicate, RoaringNavigableMap64> cache = new HashMap<>();
        Map<String, Set<LeafPredicate>> arrays = new HashMap<>();
        collectArrayPredicates(filter, arrays);
        for (Set<LeafPredicate> leaves : arrays.values()) {
            if (leaves.stream().noneMatch(leaf -> leaf.function() instanceof IsNotNull)) {
                continue;
            }
            RoaringNavigableMap64 nonNullRows = new RoaringNavigableMap64();
            for (LeafPredicate leaf : leaves) {
                nonNullRows.or(cache.computeIfAbsent(leaf, lookup));
                if (leaf.function() instanceof IsNotNull) {
                    cache.put(leaf, nonNullRows);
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

    // ES can return a whole shard for unsupported predicates. Leave those branches
    // to the normal post-filter instead of treating candidates as confirmed matches.
    private static Set<Integer> esIndexedFields(
            Set<IndexFileMeta> indexFiles, DataEvolutionIndexSchema schema) {
        Set<Integer> esFields = new HashSet<>();
        for (IndexFileMeta file : indexFiles) {
            if ("es-index".equals(file.indexType())
                    && file.globalIndexMeta().getIndexedFieldIds().size() == 1
                    && schema.isCompatible(file)) {
                esFields.add(file.globalIndexMeta().indexFieldId());
            }
        }
        return esFields;
    }

    private static Set<Integer> sortedRangeFields(
            Set<IndexFileMeta> indexFiles, DataEvolutionIndexSchema schema, Set<Integer> esFields) {
        if (esFields.isEmpty()) {
            return Collections.emptySet();
        }
        Set<Integer> fields = new HashSet<>();
        for (IndexFileMeta file : indexFiles) {
            if (isSortedRangeIndex(file.indexType())
                    && esFields.contains(file.globalIndexMeta().indexFieldId())
                    && file.globalIndexMeta().getIndexedFieldIds().size() == 1
                    && schema.isCompatible(file)) {
                fields.add(file.globalIndexMeta().indexFieldId());
            }
        }
        return fields;
    }

    private static boolean usesEsIndex(
            RowType rowType,
            Predicate predicate,
            Set<Integer> esFields,
            Set<Integer> sortedRangeFields) {
        if (esFields.isEmpty()) {
            return false;
        }
        if (predicate instanceof CompoundPredicate) {
            return DataEvolutionGlobalIndexScanner.normalizedChildren((CompoundPredicate) predicate)
                    .stream()
                    .anyMatch(child -> usesEsIndex(rowType, child, esFields, sortedRangeFields));
        }
        if (predicate instanceof LeafPredicate) {
            LeafPredicate leaf = (LeafPredicate) predicate;
            if (leaf.function() instanceof TextMatch) {
                return false;
            }
            if (leaf.fieldRefOptional().isPresent()) {
                DataField field = rowType.getField(leaf.fieldRefOptional().get().name());
                return esFields.contains(field.id())
                        && !(sortedRangeFields.contains(field.id())
                                && DataEvolutionGlobalIndexScanner.isUnsupportedEsStringRange(
                                        field, leaf));
            }
        }
        return !Collections.disjoint(esFields, collectFieldIds(rowType, predicate));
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
        List<Predicate> children = DataEvolutionGlobalIndexScanner.normalizedChildren(compound);
        Map<Predicate, RoaringNavigableMap64> bounds = new HashMap<>();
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
                if (guard || child instanceof CompoundPredicate) {
                    branches.add(child);
                } else if (child instanceof LeafPredicate
                        && ((LeafPredicate) child).function() instanceof Between) {
                    // withFilter can fold the two outer bounds before we pair them with OR arms.
                    LeafPredicate between = (LeafPredicate) child;
                    terms.add(
                            LeafPredicate.of(
                                    between.transform(),
                                    GreaterOrEqual.INSTANCE,
                                    between.literals().subList(0, 1)));
                    terms.add(
                            LeafPredicate.of(
                                    between.transform(),
                                    LessOrEqual.INSTANCE,
                                    between.literals().subList(1, 2)));
                } else {
                    terms.add(child);
                }
            }
            if (branches.isEmpty()) {
                return lookup.apply(predicate);
            }
            lookup = pairRangeBounds(terms, branches, lookup, bounds);
            terms.removeAll(bounds.keySet());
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
                return result;
            }
        }
        // Only probe a one-sided range if another arm matched rows outside its known hits.
        for (Map.Entry<Predicate, RoaringNavigableMap64> entry : bounds.entrySet()) {
            RoaringNavigableMap64 confirmed = entry.getValue();
            if (confirmed.getLongCardinality() < result.getLongCardinality()
                    || !RoaringNavigableMap64.and(result, confirmed).equals(result)) {
                result.and(RoaringNavigableMap64.or(confirmed, lookup.apply(entry.getKey())));
            }
        }
        return result;
    }

    // Each bounded scan proves both leaves. Share its rows across sibling ORs, keeping
    // closed outer ranges together and checking other outer bounds after the intersection.
    private static Function<Predicate, RoaringNavigableMap64> pairRangeBounds(
            List<Predicate> terms,
            List<Predicate> branches,
            Function<Predicate, RoaringNavigableMap64> lookup,
            Map<Predicate, RoaringNavigableMap64> bounds) {
        if (terms.stream().noneMatch(GlobalIndexEvaluator::isRangeBound)) {
            return lookup;
        }
        Set<Predicate> arms = new HashSet<>();
        for (Predicate branch : branches) {
            if (branch instanceof CompoundPredicate) {
                PredicateBuilder.splitOr(branch).stream()
                        .filter(GlobalIndexEvaluator::isRangeBound)
                        .forEach(arms::add);
            }
        }
        Map<Predicate, RoaringNavigableMap64> paired = new HashMap<>();
        for (Predicate term : terms) {
            if (!GlobalIndexEvaluator.isRangeBound(term)) {
                continue;
            }
            boolean closed = terms.stream().anyMatch(other -> complementaryBounds(term, other));
            for (Predicate arm : arms) {
                if (complementaryBounds(term, arm)) {
                    RoaringNavigableMap64 rows = lookup.apply(PredicateBuilder.and(term, arm));
                    paired.merge(arm, rows, (a, b) -> RoaringNavigableMap64.or(a, b));
                    if (!closed) {
                        bounds.merge(term, rows, (a, b) -> RoaringNavigableMap64.or(a, b));
                    }
                }
            }
        }
        return leaf -> {
            RoaringNavigableMap64 known = paired.get(leaf);
            return known == null ? lookup.apply(leaf) : known;
        };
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
     * every non-null row. Before ranking, refine unverified candidates through {@link
     * #matchingRowIds} or exclude them.
     */
    static boolean isExact(
            RowType rowType,
            Predicate filter,
            GlobalIndexEvaluator.Evaluation evaluation,
            Set<IndexFileMeta> indexFiles,
            DataEvolutionIndexSchema schema) {
        if (!evaluation.allPredicatesEvaluated() || hasSpatialFilter(filter)) {
            return false;
        }
        RoaringNavigableMap64 matches = evaluation.result().results();
        if (matches.isEmpty()) {
            return true;
        }
        List<Range> excluded =
                excludedCandidateRanges(rowType, evaluation, indexFiles, schema, matches);
        return excluded != null && excluded.stream().noneMatch(range -> intersects(matches, range));
    }

    @VisibleForTesting
    static RoaringNavigableMap64 exactResultRows(
            RowType rowType,
            Predicate filter,
            GlobalIndexEvaluator.Evaluation evaluation,
            Set<IndexFileMeta> indexFiles,
            DataEvolutionIndexSchema schema) {
        if (!evaluation.allPredicatesEvaluated() || hasSpatialFilter(filter)) {
            return new RoaringNavigableMap64();
        }
        RoaringNavigableMap64 matches = evaluation.result().results();
        if (matches.isEmpty()) {
            return new RoaringNavigableMap64();
        }
        List<Range> excluded =
                excludedCandidateRanges(rowType, evaluation, indexFiles, schema, matches);
        if (excluded == null) {
            return new RoaringNavigableMap64();
        }
        RoaringNavigableMap64 exact = null;
        for (Range range : excluded) {
            if (!intersects(matches, range)) {
                continue;
            }
            if (exact == null) {
                exact = RoaringNavigableMap64.or(new RoaringNavigableMap64(), matches);
            }
            excludeRange(exact, range.from, range.to);
            if (exact.isEmpty()) {
                return exact;
            }
        }
        return exact == null ? matches : exact;
    }

    private static void excludeRange(RoaringNavigableMap64 rows, long from, long to) {
        if (!intersects(rows, from, to)) {
            return;
        }
        if (to - from < MAX_EXCLUSION_WINDOW) {
            RoaringNavigableMap64 mask = new RoaringNavigableMap64();
            if (to == Long.MAX_VALUE) {
                // addRange converts the inclusive end to an exclusive bound.
                mask.add(Long.MAX_VALUE);
                if (from < Long.MAX_VALUE) {
                    mask.addRange(new Range(from, Long.MAX_VALUE - 1));
                }
            } else {
                mask.addRange(new Range(from, to));
            }
            rows.andNot(mask);
            return;
        }
        long mid = from + ((to - from) >>> 1);
        excludeRange(rows, from, mid);
        excludeRange(rows, mid + 1, to);
    }

    private static boolean intersects(RoaringNavigableMap64 matches, Range range) {
        return intersects(matches, range.from, range.to);
    }

    private static boolean intersects(RoaringNavigableMap64 matches, long from, long to) {
        return matches.contains(to) || matches.intersects(from, to);
    }

    /** Metadata ranges with unverified candidates, or null if no hit can be proven. */
    @Nullable
    private static List<Range> excludedCandidateRanges(
            RowType rowType,
            GlobalIndexEvaluator.Evaluation evaluation,
            Set<IndexFileMeta> indexFiles,
            DataEvolutionIndexSchema schema,
            RoaringNavigableMap64 matches) {
        Map<Integer, List<IndexFileMeta>> filesByField = new HashMap<>();
        for (IndexFileMeta file : indexFiles) {
            // Full-text indexes never serve candidate-only string or spatial predicates.
            if (TextMatch.INDEX_TYPE.equals(file.indexType())) {
                continue;
            }
            GlobalIndexMeta meta = file.globalIndexMeta();
            // Only single-column indexes covering surviving rows can contribute candidates.
            if ((meta.extraFieldIds() == null || meta.extraFieldIds().length == 0)
                    && intersects(matches, meta.rowRange())
                    && schema.isCompatible(file)) {
                filesByField
                        .computeIfAbsent(meta.indexFieldId(), id -> new ArrayList<>())
                        .add(file);
            }
        }
        Range matchSpan = new Range(matches.toArray(1)[0], matches.last());
        List<Range> excluded = new ArrayList<>();
        Map<Integer, List<Range>> exactRangeCoverage = new HashMap<>();
        for (Predicate evaluated : evaluation.evaluatedPredicates()) {
            if (!collectExclusions(
                    evaluated, rowType, filesByField, exactRangeCoverage, matchSpan, excluded)) {
                return null;
            }
        }
        if (excluded.isEmpty()) {
            return Collections.emptyList();
        }
        List<Range> clipped =
                Range.and(
                        Collections.singletonList(matchSpan),
                        Range.sortAndMergeOverlap(excluded, true));
        return clipped.size() == 1 && clipped.get(0).equals(matchSpan) ? null : clipped;
    }

    /** An envelope can prune spatial matches, but exact geometry must decide ranked slots. */
    static boolean shouldRefine(FileStoreTable table, Predicate predicate) {
        return table.coreOptions().globalIndexFilterRefineFromData() || hasSpatialFilter(predicate);
    }

    private static boolean hasSpatialFilter(Predicate predicate) {
        if (predicate instanceof CompoundPredicate) {
            return ((CompoundPredicate) predicate)
                    .children().stream().anyMatch(FilteredRowIdReader::hasSpatialFilter);
        }
        return predicate instanceof LeafPredicate
                && ((LeafPredicate) predicate).transform() instanceof GeometryIntersectsTransform;
    }

    private static boolean collectExclusions(
            Predicate predicate,
            RowType rowType,
            Map<Integer, List<IndexFileMeta>> filesByField,
            Map<Integer, List<Range>> exactRangeCoverage,
            Range matchSpan,
            List<Range> excluded) {
        if (predicate instanceof CompoundPredicate) {
            for (Predicate child : ((CompoundPredicate) predicate).children()) {
                if (!collectExclusions(
                        child, rowType, filesByField, exactRangeCoverage, matchSpan, excluded)) {
                    return false;
                }
            }
            return true;
        }
        if (!(predicate instanceof LeafPredicate)) {
            return true;
        }
        LeafPredicate leaf = (LeafPredicate) predicate;
        if (leaf.transform() instanceof GeometryIntersectsTransform) {
            return false;
        }
        LeafFunction function = leaf.function();
        if (function instanceof Contains
                || function instanceof EndsWith
                || function instanceof Like) {
            List<IndexFileMeta> files =
                    leaf.fieldRefOptional()
                            .map(ref -> filesByField.get(rowType.getField(ref.name()).id()))
                            .orElse(Collections.emptyList());
            List<Range> exact = new ArrayList<>();
            for (IndexFileMeta file : files) {
                (isExactStringMatch(file.indexType(), function) ? exact : excluded)
                        .add(file.globalIndexMeta().rowRange());
            }
            if (exact.isEmpty()) {
                return false;
            }
            excluded.addAll(excludeRanges(matchSpan, Range.sortAndMergeOverlap(exact, true)));
        } else {
            for (int id : collectFieldIds(rowType, leaf)) {
                DataField field = rowType.getField(id);
                List<IndexFileMeta> files = filesByField.getOrDefault(id, Collections.emptyList());
                for (IndexFileMeta file : files) {
                    if (RTreeGlobalIndexerFactory.IDENTIFIER.equals(file.indexType())
                            && !RTreeGlobalIndexerFactory.canEvaluate(
                                    Collections.singletonList(field), leaf)) {
                        excluded.add(file.globalIndexMeta().rowRange());
                    } else if ("es-index".equals(file.indexType())
                            && DataEvolutionGlobalIndexScanner.isUnsupportedEsStringRange(
                                    field, leaf)) {
                        List<Range> exact =
                                exactRangeCoverage.computeIfAbsent(
                                        id, ignored -> sortedIndexCoverage(files));
                        excluded.addAll(excludeRanges(file.globalIndexMeta().rowRange(), exact));
                    }
                }
            }
        }
        return true;
    }

    private static boolean isSortedRangeIndex(String type) {
        return BTreeGlobalIndexerFactory.IDENTIFIER.equals(type)
                || BitmapGlobalIndexerFactory.IDENTIFIER.equals(type);
    }

    private static List<Range> sortedIndexCoverage(List<IndexFileMeta> files) {
        List<Range> ranges = new ArrayList<>();
        for (IndexFileMeta file : files) {
            if (isSortedRangeIndex(file.indexType())) {
                ranges.add(file.globalIndexMeta().rowRange());
            }
        }
        return Range.sortAndMergeOverlap(ranges, true);
    }

    private static List<Range> excludeRanges(Range range, List<Range> sortedMerged) {
        if (sortedMerged.isEmpty()) {
            return Collections.singletonList(range);
        }
        Range last = sortedMerged.get(sortedMerged.size() - 1);
        // Skip a covered tail so Range.exclude never advances past Long.MAX_VALUE.
        if (last.to >= range.to && last.from <= range.to) {
            if (last.from <= range.from) {
                return Collections.emptyList();
            }
            range = new Range(range.from, last.from - 1);
        }
        return range.exclude(sortedMerged);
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
        return matchingRowIds(rows, candidateSplits, null);
    }

    @VisibleForTesting
    RoaringNavigableMap64 matchingRowIds(
            RoaringNavigableMap64 rows,
            @Nullable List<Split> candidateSplits,
            @Nullable ExecutorService executorOverride) {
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
        if (candidateSplits.isEmpty()) {
            return matching;
        }
        ReadBuilder filteredReadBuilder = readBuilder(readTable, readType, true);
        int parallelism = table.coreOptions().toConfiguration().get(GLOBAL_INDEX_THREAD_NUM);
        checkArgument(
                parallelism > 0,
                "Option '%s' must be greater than 0.",
                GLOBAL_INDEX_THREAD_NUM.key());
        int workerCount = Math.min(parallelism, candidateSplits.size());
        if (workerCount <= 1) {
            TableRead tableRead = filteredReadBuilder.newRead().executeFilter();
            for (Split split : candidateSplits) {
                readSplit(tableRead, split, rowIdIndex, rows, matching, null);
            }
            return matching;
        }
        ExecutorService executor =
                executorOverride != null
                        ? executorOverride
                        : GlobalIndexReadThreadPool.getExecutorService(workerCount);
        return matchingRowIdsConcurrently(
                filteredReadBuilder, candidateSplits, rowIdIndex, rows, workerCount, executor);
    }

    private RoaringNavigableMap64 matchingRowIdsConcurrently(
            ReadBuilder filteredReadBuilder,
            List<Split> candidateSplits,
            int rowIdIndex,
            RoaringNavigableMap64 rows,
            int workerCount,
            ExecutorService executor) {
        AtomicInteger nextSplit = new AtomicInteger(0);
        AtomicReference<Throwable> firstFailure = new AtomicReference<>();
        ClassLoader contextClassLoader = Thread.currentThread().getContextClassLoader();
        ConcurrentReadState state = new ConcurrentReadState(workerCount);
        try {
            for (int i = 0; i < workerCount; i++) {
                if (firstFailure.get() != null) {
                    break;
                }
                if (Thread.currentThread().isInterrupted()) {
                    throw new RuntimeException(
                            "Interrupted while evaluating the row filter on table data.",
                            new InterruptedException());
                }
                int workerIndex = i;
                Future<?> future =
                        executor.submit(
                                () -> {
                                    synchronized (state.lock) {
                                        if (state.states[workerIndex] != WORKER_PENDING
                                                || firstFailure.get() != null) {
                                            if (state.states[workerIndex] == WORKER_PENDING) {
                                                state.states[workerIndex] = WORKER_CANCELLED;
                                            }
                                            state.lock.notifyAll();
                                            return;
                                        }
                                        state.states[workerIndex] = WORKER_RUNNING;
                                        state.startedCount++;
                                        state.runningCount++;
                                        state.lock.notifyAll();
                                    }
                                    Thread currentThread = Thread.currentThread();
                                    ClassLoader previous = currentThread.getContextClassLoader();
                                    currentThread.setContextClassLoader(contextClassLoader);
                                    RoaringNavigableMap64 localMatching = null;
                                    try {
                                        localMatching =
                                                readSplitsConcurrently(
                                                        filteredReadBuilder,
                                                        candidateSplits,
                                                        nextSplit,
                                                        firstFailure,
                                                        rowIdIndex,
                                                        rows);
                                    } catch (Throwable t) {
                                        if (firstFailure.compareAndSet(null, t)) {
                                            cancelWorkers(state, workerIndex, true);
                                        }
                                    } finally {
                                        currentThread.setContextClassLoader(previous);
                                        synchronized (state.lock) {
                                            state.results[workerIndex] = localMatching;
                                            state.states[workerIndex] = WORKER_DONE;
                                            state.runningCount--;
                                            state.lock.notifyAll();
                                        }
                                    }
                                });
                boolean cancelSubmitted = false;
                synchronized (state.lock) {
                    state.futures[workerIndex] = future;
                    if (firstFailure.get() != null) {
                        if (state.states[workerIndex] == WORKER_PENDING) {
                            state.states[workerIndex] = WORKER_CANCELLED;
                        }
                        cancelSubmitted = true;
                    }
                }
                if (cancelSubmitted) {
                    future.cancel(true);
                    break;
                }
            }

            boolean fallbackToCaller = false;
            List<Future<?>> unstartedToCancel = null;
            long startWaitDeadlineNanos =
                    System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(WORKER_START_WAIT_MILLIS);
            synchronized (state.lock) {
                while (firstFailure.get() == null && state.startedCount == 0) {
                    long remainingNanos = startWaitDeadlineNanos - System.nanoTime();
                    if (remainingNanos <= 0L) {
                        unstartedToCancel = cancelPendingLocked(state);
                        fallbackToCaller = true;
                        break;
                    }
                    waitLocked(state.lock, remainingNanos);
                }
            }

            Throwable failure = firstFailure.get();
            if (failure != null) {
                throw failure;
            }

            if (fallbackToCaller) {
                cancelFutures(unstartedToCancel, false);
                return readSplitsConcurrently(
                        filteredReadBuilder,
                        candidateSplits,
                        nextSplit,
                        firstFailure,
                        rowIdIndex,
                        rows);
            }

            synchronized (state.lock) {
                while (firstFailure.get() == null) {
                    if (state.runningCount == 0
                            && (nextSplit.get() >= candidateSplits.size()
                                    || !hasPendingWorkersLocked(state))) {
                        unstartedToCancel = cancelPendingLocked(state);
                        break;
                    }
                    waitLocked(state.lock, 0L);
                }
            }

            failure = firstFailure.get();
            if (failure != null) {
                throw failure;
            }

            cancelFutures(unstartedToCancel, false);
            RoaringNavigableMap64 matching = new RoaringNavigableMap64();
            for (RoaringNavigableMap64 partial : state.results) {
                if (partial != null) {
                    matching.or(partial);
                }
            }
            return matching;
        } catch (Throwable t) {
            firstFailure.compareAndSet(null, t);
            cancelWorkers(state, -1, true);
            awaitWorkersStop(state, WORKER_CANCEL_DRAIN_MILLIS);
            rethrow(firstFailure.get());
            throw new AssertionError("Unreachable");
        }
    }

    private static void cancelWorkers(
            ConcurrentReadState state, int excludeIndex, boolean mayInterrupt) {
        List<Future<?>> toCancel = new ArrayList<>(state.futures.length);
        synchronized (state.lock) {
            for (int i = 0; i < state.states.length; i++) {
                if (i == excludeIndex) {
                    continue;
                }
                if (state.states[i] == WORKER_PENDING) {
                    state.states[i] = WORKER_CANCELLED;
                }
                if (state.futures[i] != null) {
                    toCancel.add(state.futures[i]);
                }
            }
            state.lock.notifyAll();
        }
        cancelFutures(toCancel, mayInterrupt);
    }

    private static List<Future<?>> cancelPendingLocked(ConcurrentReadState state) {
        List<Future<?>> toCancel = new ArrayList<>();
        for (int i = 0; i < state.states.length; i++) {
            if (state.states[i] == WORKER_PENDING) {
                state.states[i] = WORKER_CANCELLED;
                if (state.futures[i] != null) {
                    toCancel.add(state.futures[i]);
                }
            }
        }
        return toCancel;
    }

    private static boolean hasPendingWorkersLocked(ConcurrentReadState state) {
        for (int workerState : state.states) {
            if (workerState == WORKER_PENDING) {
                return true;
            }
        }
        return false;
    }

    private static void cancelFutures(@Nullable List<Future<?>> futures, boolean mayInterrupt) {
        if (futures == null) {
            return;
        }
        for (Future<?> future : futures) {
            future.cancel(mayInterrupt);
        }
    }

    private static void waitLocked(Object lock, long timeoutNanos) {
        try {
            if (timeoutNanos <= 0L) {
                lock.wait();
            } else {
                long millis = timeoutNanos / 1_000_000L;
                int nanos = (int) (timeoutNanos % 1_000_000L);
                lock.wait(millis, nanos);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(
                    "Interrupted while evaluating the row filter on table data.", e);
        }
    }

    private static void awaitWorkersStop(ConcurrentReadState state, long timeoutMillis) {
        boolean interrupted = Thread.interrupted();
        long deadlineNanos = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
        try {
            synchronized (state.lock) {
                while (state.runningCount > 0) {
                    long remainingNanos = deadlineNanos - System.nanoTime();
                    if (remainingNanos <= 0L) {
                        break;
                    }
                    long millis = remainingNanos / 1_000_000L;
                    int nanos = (int) (remainingNanos % 1_000_000L);
                    try {
                        state.lock.wait(millis, nanos);
                    } catch (InterruptedException e) {
                        interrupted = true;
                    }
                }
            }
        } finally {
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private static final class ConcurrentReadState {
        final Object lock = new Object();
        final int[] states;
        final Future<?>[] futures;
        final RoaringNavigableMap64[] results;
        int startedCount;
        int runningCount;

        ConcurrentReadState(int workerCount) {
            this.states = new int[workerCount];
            this.futures = new Future<?>[workerCount];
            this.results = new RoaringNavigableMap64[workerCount];
        }
    }

    private RoaringNavigableMap64 readSplitsConcurrently(
            ReadBuilder filteredReadBuilder,
            List<Split> candidateSplits,
            AtomicInteger nextSplit,
            AtomicReference<Throwable> firstFailure,
            int rowIdIndex,
            RoaringNavigableMap64 rows) {
        RoaringNavigableMap64 localMatching = new RoaringNavigableMap64();
        TableRead tableRead = null;
        while (firstFailure.get() == null) {
            if (Thread.currentThread().isInterrupted()) {
                throw new RuntimeException(
                        "Interrupted while evaluating the row filter on table data.",
                        new InterruptedException());
            }
            int index = nextSplit.getAndIncrement();
            if (index >= candidateSplits.size()) {
                break;
            }
            if (tableRead == null) {
                tableRead = filteredReadBuilder.newRead().executeFilter();
            }
            readSplit(
                    tableRead,
                    candidateSplits.get(index),
                    rowIdIndex,
                    rows,
                    localMatching,
                    firstFailure);
        }
        return localMatching;
    }

    private void readSplit(
            TableRead tableRead,
            Split split,
            int rowIdIndex,
            RoaringNavigableMap64 rows,
            RoaringNavigableMap64 matching,
            @Nullable AtomicReference<Throwable> firstFailure) {
        try (RecordReader<InternalRow> reader = tableRead.createReader(split)) {
            RecordReader.RecordIterator<InternalRow> batch;
            while (!shouldStop(firstFailure) && (batch = reader.readBatch()) != null) {
                try {
                    InternalRow row;
                    while (!shouldStop(firstFailure) && (row = batch.next()) != null) {
                        long rowId = row.getLong(rowIdIndex);
                        if (rows.contains(rowId)) {
                            matching.add(rowId);
                        }
                    }
                } finally {
                    batch.releaseBatch();
                }
            }
        } catch (IOException e) {
            throw new RuntimeException("Failed to evaluate the row filter on table data.", e);
        }
    }

    private static boolean shouldStop(@Nullable AtomicReference<Throwable> firstFailure) {
        return firstFailure != null
                && (firstFailure.get() != null || Thread.currentThread().isInterrupted());
    }

    private static void rethrow(Throwable failure) {
        if (failure instanceof Error) {
            throw (Error) failure;
        }
        if (failure instanceof RuntimeException) {
            throw (RuntimeException) failure;
        }
        throw new RuntimeException("Failed to evaluate the row filter on table data.", failure);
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
        return table.copyWithoutTimeTravel(TimeTravelUtil.snapshotOptions(planSnapshot.id()));
    }
}
