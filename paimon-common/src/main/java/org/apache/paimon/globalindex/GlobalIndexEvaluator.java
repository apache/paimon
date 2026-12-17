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

package org.apache.paimon.globalindex;

import org.apache.paimon.globalindex.RangePlanningGlobalIndexReader.RangeScan;
import org.apache.paimon.predicate.And;
import org.apache.paimon.predicate.ArrayContains;
import org.apache.paimon.predicate.ArrayContainsAll;
import org.apache.paimon.predicate.ArrayFieldTransform;
import org.apache.paimon.predicate.ArraysOverlap;
import org.apache.paimon.predicate.BBoxIntersects;
import org.apache.paimon.predicate.CompoundFunction;
import org.apache.paimon.predicate.CompoundPredicate;
import org.apache.paimon.predicate.Equal;
import org.apache.paimon.predicate.FieldRef;
import org.apache.paimon.predicate.GeometryIntersectsTransform;
import org.apache.paimon.predicate.GreaterOrEqual;
import org.apache.paimon.predicate.GreaterThan;
import org.apache.paimon.predicate.In;
import org.apache.paimon.predicate.IsNaN;
import org.apache.paimon.predicate.IsNotNull;
import org.apache.paimon.predicate.LeafBinaryFunction;
import org.apache.paimon.predicate.LeafFunction;
import org.apache.paimon.predicate.LeafNAryFunction;
import org.apache.paimon.predicate.LeafPredicate;
import org.apache.paimon.predicate.LeafTernaryFunction;
import org.apache.paimon.predicate.LessOrEqual;
import org.apache.paimon.predicate.LessThan;
import org.apache.paimon.predicate.NotEqual;
import org.apache.paimon.predicate.NotIn;
import org.apache.paimon.predicate.Or;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateRemapper;
import org.apache.paimon.predicate.TopN;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.IOUtils;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.RoaringNavigableMap64;

import javax.annotation.Nullable;

import java.io.Closeable;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Deque;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.function.IntFunction;
import java.util.stream.Collectors;

import static org.apache.paimon.utils.Preconditions.checkArgument;

/** Predicate for filtering data using global indexes. */
public class GlobalIndexEvaluator implements Closeable {

    private final RowType rowType;
    private final IntFunction<Collection<GlobalIndexReader>> readersFunction;
    private final Map<Integer, Collection<GlobalIndexReader>> indexReadersCache;
    private final ContainsRefinementEvaluator containsRefinementEvaluator;
    @Nullable private final GlobalIndexResult eligibleRows;

    public GlobalIndexEvaluator(
            RowType rowType, IntFunction<Collection<GlobalIndexReader>> readersFunction) {
        this(rowType, readersFunction, null);
    }

    private GlobalIndexEvaluator(
            RowType rowType,
            IntFunction<Collection<GlobalIndexReader>> readersFunction,
            @Nullable GlobalIndexResult eligibleRows) {
        this.rowType = rowType;
        this.readersFunction = readersFunction;
        this.eligibleRows = eligibleRows;
        this.indexReadersCache = new ConcurrentHashMap<>();
        this.containsRefinementEvaluator =
                new ContainsRefinementEvaluator(
                        rowType,
                        fieldId ->
                                indexReadersCache.computeIfAbsent(fieldId, readersFunction::apply),
                        this::visitAsync,
                        this::combineResults);
    }

    public Optional<GlobalIndexResult> evaluate(@Nullable Predicate predicate) {
        return await(evaluateAsync(predicate));
    }

    /**
     * Evaluate the predicate asynchronously. Keep this evaluator open until the future completes.
     */
    public CompletableFuture<Optional<GlobalIndexResult>> evaluateAsync(
            @Nullable Predicate predicate) {
        if (predicate == null) {
            return CompletableFuture.completedFuture(Optional.empty());
        }
        return visitAsync(predicate).thenApply(result -> result.map(Evaluation::result));
    }

    /** Evaluate the predicate and return the fields whose supported indexes contributed. */
    public Optional<Evaluation> evaluateWithContributingFields(@Nullable Predicate predicate) {
        if (predicate == null) {
            return Optional.empty();
        }
        return await(visitAsync(predicate));
    }

    /** Evaluate branch proofs only within the rows eligible for ranking. */
    public Optional<Evaluation> evaluateWithContributingFields(
            @Nullable Predicate predicate, RoaringNavigableMap64 eligibleRows) {
        return new GlobalIndexEvaluator(
                        rowType,
                        fieldId ->
                                indexReadersCache.computeIfAbsent(fieldId, readersFunction::apply),
                        GlobalIndexResult.create(eligibleRows))
                .evaluateWithContributingFields(predicate);
    }

    public Optional<GlobalIndexResult> evaluateTopN(TopN topN) {
        FieldRef fieldRef = topN.orders().get(0).field();
        int fieldId = rowType.getField(fieldRef.name()).id();
        Collection<GlobalIndexReader> readers =
                indexReadersCache.computeIfAbsent(fieldId, readersFunction::apply);

        if (readers.isEmpty()) {
            return Optional.empty();
        }
        checkArgument(readers.size() == 1, "TopN expects one aggregated global index reader.");
        return await(readers.iterator().next().visitTopN(topN));
    }

    private <T> T await(CompletableFuture<T> future) {
        try {
            return future.get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Interrupted during index evaluation", e);
        } catch (ExecutionException e) {
            if (e.getCause() instanceof RuntimeException) {
                throw (RuntimeException) e.getCause();
            }
            if (e.getCause() instanceof Error) {
                throw (Error) e.getCause();
            }
            throw new RuntimeException(e.getCause());
        }
    }

    private CompletableFuture<Optional<Evaluation>> visitAsync(Predicate predicate) {
        CompletableFuture<Optional<Evaluation>> result =
                predicate instanceof LeafPredicate
                        ? visitLeafAsync((LeafPredicate) predicate)
                        : visitCompoundAsync((CompoundPredicate) predicate);
        return eligibleRows == null
                ? result
                : result.thenApply(value -> value.map(this::restrictToEligibleRows));
    }

    private Evaluation restrictToEligibleRows(Evaluation evaluation) {
        GlobalIndexResult matches = evaluation.result().and(eligibleRows);
        boolean empty = matches.results().isEmpty();
        return new Evaluation(
                matches,
                evaluation.contributingFieldIds(),
                evaluation.coveredRanges(),
                empty || evaluation.allPredicatesEvaluated(),
                empty ? Collections.emptyList() : evaluation.evaluatedPredicates());
    }

    private CompletableFuture<Optional<Evaluation>> visitLeafAsync(LeafPredicate predicate) {
        LeafPredicate lookup = indexLookup(predicate, rowType);
        Optional<FieldRef> fieldRefOptional = indexField(lookup);
        if (!fieldRefOptional.isPresent()) {
            return CompletableFuture.completedFuture(Optional.empty());
        }
        FieldRef fieldRef = fieldRefOptional.get();
        int fieldId = rowType.getField(fieldRef.name()).id();
        Collection<GlobalIndexReader> readers =
                indexReadersCache.computeIfAbsent(fieldId, readersFunction::apply);
        List<CompletableFuture<Optional<GlobalIndexResult>>> futures =
                new ArrayList<>(readers.size());
        for (GlobalIndexReader reader : readers) {
            futures.add(visitLeaf(reader, lookup));
        }
        return combineFieldResults(predicate, fieldId, futures);
    }

    static Optional<FieldRef> indexField(LeafPredicate leaf) {
        return leaf.transform() instanceof ArrayFieldTransform
                ? Optional.of(((ArrayFieldTransform) leaf.transform()).fieldRef())
                : leaf.fieldRefOptional();
    }

    static CompletableFuture<Optional<GlobalIndexResult>> visitLeaf(
            GlobalIndexReader reader, LeafPredicate leaf) {
        if (leaf.transform() instanceof ArrayFieldTransform) {
            ArrayFieldTransform transform = (ArrayFieldTransform) leaf.transform();
            return reader.visitArrayField(
                    transform.fieldRef(), transform.fieldId(), leaf.function(), leaf.literals());
        }
        return leaf.function().visit(reader, leaf.fieldRefOptional().get(), leaf.literals());
    }

    static LeafPredicate indexLookup(LeafPredicate leaf, RowType rowType) {
        if (leaf.transform() instanceof ArrayFieldTransform) {
            FieldRef parent = ((ArrayFieldTransform) leaf.transform()).fieldRef();
            // Saved literals must use the current child type before index key encoding.
            if (!parent.type().equals(rowType.getField(parent.name()).type())) {
                return (LeafPredicate) PredicateRemapper.remap(leaf, rowType);
            }
        }
        return indexLookup(leaf);
    }

    static LeafPredicate indexLookup(LeafPredicate leaf) {
        if (leaf.transform() instanceof GeometryIntersectsTransform
                && leaf.function() instanceof Equal
                && Boolean.TRUE.equals(leaf.literals().get(0))) {
            return ((GeometryIntersectsTransform) leaf.transform()).envelopeFilter().orElse(leaf);
        }
        return leaf;
    }

    private static CompletableFuture<Optional<Evaluation>> combineFieldResults(
            Predicate predicate,
            int fieldId,
            List<CompletableFuture<Optional<GlobalIndexResult>>> readerFutures) {
        return CompletableFuture.allOf(readerFutures.toArray(new CompletableFuture[0]))
                .thenApply(
                        v -> {
                            Optional<GlobalIndexResult> compoundResult = Optional.empty();
                            for (CompletableFuture<Optional<GlobalIndexResult>> f : readerFutures) {
                                Optional<GlobalIndexResult> childResult = f.join();
                                if (!childResult.isPresent()) {
                                    continue;
                                }
                                if (compoundResult.isPresent()) {
                                    compoundResult =
                                            Optional.of(
                                                    compoundResult.get().and(childResult.get()));
                                } else {
                                    compoundResult = childResult;
                                }
                                if (compoundResult.get().results().isEmpty()) {
                                    break;
                                }
                            }
                            return compoundResult.map(
                                    result ->
                                            new Evaluation(
                                                    result,
                                                    Collections.singleton(fieldId),
                                                    null,
                                                    true,
                                                    result.results().isEmpty()
                                                            ? Collections.emptyList()
                                                            : Collections.singletonList(
                                                                    predicate)));
                        });
    }

    /** Combine adjacent comparisons in a flattened list when the reader supports IN and NOT IN. */
    public static void combineInPredicates(
            CompoundFunction function,
            List<Predicate> children,
            java.util.function.Predicate<FieldRef> supported) {
        for (int i = 0; i < children.size(); i++) {
            LeafPredicate in = sameColumnIn(function, children, i);
            if (in == null) {
                continue;
            }
            if (supported.test(in.fieldRefOptional().get())) {
                children.set(i, in);
                children.subList(i + 1, i + in.literals().size()).clear();
            } else {
                i += in.literals().size() - 1;
            }
        }
    }

    /** Recover a run of same-field comparisons expanded from IN or NOT IN by PredicateBuilder. */
    @Nullable
    public static LeafPredicate sameColumnIn(
            CompoundFunction function, List<Predicate> children, int start) {
        if (start + 1 >= children.size() || !(children.get(start) instanceof LeafPredicate)) {
            return null;
        }
        boolean negated = function instanceof And;
        LeafFunction comparison = negated ? NotEqual.INSTANCE : Equal.INSTANCE;
        LeafPredicate first = (LeafPredicate) children.get(start);
        Optional<FieldRef> field = first.fieldRefOptional();
        if (!comparison.equals(first.function()) || !field.isPresent()) {
            return null;
        }
        List<Object> literals = new ArrayList<>();
        literals.add(first.literals().get(0));
        for (int i = start + 1; i < children.size(); i++) {
            if (!(children.get(i) instanceof LeafPredicate)) {
                break;
            }
            LeafPredicate leaf = (LeafPredicate) children.get(i);
            if (!comparison.equals(leaf.function()) || !field.equals(leaf.fieldRefOptional())) {
                break;
            }
            literals.add(leaf.literals().get(0));
        }
        return literals.size() == 1
                ? null
                : LeafPredicate.of(
                        first.transform(), negated ? NotIn.INSTANCE : In.INSTANCE, literals);
    }

    private CompletableFuture<Optional<Evaluation>> visitCompoundAsync(
            CompoundPredicate predicate) {
        List<Predicate> children = normalizedChildren(predicate);
        CompletableFuture<Optional<Evaluation>> refined =
                containsRefinementEvaluator.evaluate(children, predicate);
        if (refined != null) {
            return refined;
        }
        List<CompletableFuture<Optional<Evaluation>>> childFutures =
                new ArrayList<>(children.size());
        for (int i = 0; i < children.size(); i++) {
            LeafPredicate in = sameColumnIn(predicate.function(), children, i);
            if (in != null) {
                int end = i + in.literals().size();
                childFutures.add(
                        visitInAsync(in, new ArrayList<>(children.subList(i, end)), predicate));
                i = end - 1;
                continue;
            }
            Predicate child = children.get(i);
            CompletableFuture<Optional<Evaluation>> range = null;
            if (predicate.function() instanceof And && isRangeBound(child)) {
                LeafPredicate first = (LeafPredicate) child;
                // ponytail: pair search is quadratic in filter count; group by field for large
                // conjunctions.
                for (int j = i + 1; j < children.size(); j++) {
                    Predicate other = children.get(j);
                    if (!isRangeBound(other)) {
                        continue;
                    }
                    LeafPredicate second = (LeafPredicate) other;
                    if (isLowerBound(first) == isLowerBound(second)
                            || !first.fieldRefOptional().equals(second.fieldRefOptional())) {
                        continue;
                    }
                    LeafPredicate lower = isLowerBound(first) ? first : second;
                    LeafPredicate upper = isLowerBound(first) ? second : first;
                    range = visitRangeAsync(lower, upper);
                    children.remove(j);
                    break;
                }
            }
            childFutures.add(range == null ? visitAsync(child) : range);
        }
        return combineAsync(childFutures, predicate);
    }

    private CompletableFuture<Optional<Evaluation>> visitInAsync(
            LeafPredicate in, List<Predicate> comparisons, CompoundPredicate parent) {
        // Submit fallback tasks outside the completing reader's executor, which may have only
        // one permit. Some indexes only support individual comparisons.
        return visitAsync(in)
                .thenComposeAsync(
                        result -> {
                            if (result.isPresent()) {
                                return CompletableFuture.completedFuture(result);
                            }
                            return combineAsync(
                                    comparisons.stream()
                                            .map(this::visitAsync)
                                            .collect(Collectors.toList()),
                                    parent);
                        });
    }

    private CompletableFuture<Optional<Evaluation>> combineAsync(
            List<CompletableFuture<Optional<Evaluation>>> childFutures,
            CompoundPredicate predicate) {
        return CompletableFuture.allOf(childFutures.toArray(new CompletableFuture[0]))
                .thenApply(
                        v -> {
                            List<Optional<Evaluation>> results = new ArrayList<>();
                            for (CompletableFuture<Optional<Evaluation>> f : childFutures) {
                                results.add(f.join());
                            }
                            return combineResults(results, predicate);
                        });
    }

    private CompletableFuture<Optional<Evaluation>> visitRangeAsync(
            LeafPredicate lower, LeafPredicate upper) {
        CompoundPredicate range = new CompoundPredicate(And.INSTANCE, Arrays.asList(lower, upper));
        int fieldId = rowType.getField(lower.fieldRefOptional().get().name()).id();
        Collection<GlobalIndexReader> readers =
                indexReadersCache.computeIfAbsent(fieldId, readersFunction::apply);
        List<GlobalIndexReader> fallbackReaders = new ArrayList<>(readers.size());
        List<CompletableFuture<Optional<GlobalIndexResult>>> futures =
                new ArrayList<>(readers.size());
        for (GlobalIndexReader reader : readers) {
            Optional<RangeScan> scan = planRange(reader, range);
            if (scan.isPresent()) {
                fallbackReaders.add(reader);
                futures.add(scan.get().execute());
            }
        }
        if (futures.isEmpty()) {
            return CompletableFuture.completedFuture(Optional.empty());
        }
        return combineFieldResults(range, fieldId, futures)
                .thenComposeAsync(
                        result -> {
                            if (result.isPresent()) {
                                return CompletableFuture.completedFuture(
                                        eligibleRows == null
                                                ? result
                                                : result.map(this::restrictToEligibleRows));
                            }
                            return evaluateBounds(rowType, fallbackReaders, range, eligibleRows);
                        });
    }

    static Optional<RangeScan> planRange(GlobalIndexReader reader, CompoundPredicate range) {
        LeafPredicate lower = (LeafPredicate) range.children().get(0);
        LeafPredicate upper = (LeafPredicate) range.children().get(1);
        return RangePlanningGlobalIndexReader.planRange(
                reader,
                lower.fieldRefOptional().get(),
                lower.literals().get(0),
                upper.literals().get(0),
                lower.function() instanceof GreaterOrEqual,
                upper.function() instanceof LessOrEqual);
    }

    /** Retry only the individual bounds on readers that may still evaluate them. */
    static CompletableFuture<Optional<Evaluation>> evaluateBounds(
            RowType rowType,
            Collection<GlobalIndexReader> readers,
            CompoundPredicate range,
            @Nullable GlobalIndexResult eligibleRows) {
        GlobalIndexEvaluator fallback =
                new GlobalIndexEvaluator(rowType, id -> readers, eligibleRows);
        return fallback.visitAsync(range.children().get(0))
                .thenCombine(
                        fallback.visitAsync(range.children().get(1)),
                        (left, right) ->
                                fallback.combineResults(Arrays.asList(left, right), range));
    }

    public static boolean isRangeBound(Predicate predicate) {
        if (!(predicate instanceof LeafPredicate)) {
            return false;
        }
        LeafPredicate leaf = (LeafPredicate) predicate;
        return leaf.fieldRefOptional().isPresent()
                && (isLowerBound(leaf)
                        || leaf.function() instanceof LessThan
                        || leaf.function() instanceof LessOrEqual)
                && leaf.literals().get(0) != null;
    }

    public static boolean isLowerBound(LeafPredicate leaf) {
        return leaf.function() instanceof GreaterThan || leaf.function() instanceof GreaterOrEqual;
    }

    private Optional<Evaluation> combineResults(
            List<Optional<Evaluation>> results, CompoundPredicate predicate) {
        Set<Integer> contributingFieldIds = new HashSet<>();
        List<Predicate> evaluatedPredicates = new ArrayList<>();
        boolean allPredicatesEvaluated = true;
        if (predicate.function() instanceof Or) {
            GlobalIndexResult compoundResult = GlobalIndexResult.createEmpty();
            for (Optional<Evaluation> child : results) {
                if (!child.isPresent()) {
                    return Optional.empty();
                }
                compoundResult = compoundResult.or(child.get().result());
                contributingFieldIds.addAll(child.get().contributingFieldIds());
                if (!child.get().result().results().isEmpty()) {
                    evaluatedPredicates.addAll(child.get().evaluatedPredicates());
                }
                allPredicatesEvaluated &= child.get().allPredicatesEvaluated();
            }
            return Optional.of(
                    new Evaluation(
                            compoundResult,
                            contributingFieldIds,
                            null,
                            allPredicatesEvaluated,
                            evaluatedPredicates));
        } else {
            Optional<GlobalIndexResult> compoundResult = Optional.empty();
            for (Optional<Evaluation> child : results) {
                if (child.isPresent()) {
                    if (compoundResult.isPresent()) {
                        compoundResult =
                                Optional.of(compoundResult.get().and(child.get().result()));
                    } else {
                        compoundResult = Optional.of(child.get().result());
                    }
                    contributingFieldIds.addAll(child.get().contributingFieldIds());
                    evaluatedPredicates.addAll(child.get().evaluatedPredicates());
                    allPredicatesEvaluated &= child.get().allPredicatesEvaluated();
                } else {
                    allPredicatesEvaluated = false;
                }
                if (compoundResult.isPresent() && compoundResult.get().results().isEmpty()) {
                    // An empty intersection decides this branch regardless of later conjuncts.
                    allPredicatesEvaluated = true;
                    evaluatedPredicates.clear();
                    break;
                }
            }
            final boolean complete = allPredicatesEvaluated;
            return compoundResult.map(
                    result ->
                            new Evaluation(
                                    result,
                                    contributingFieldIds,
                                    null,
                                    complete,
                                    evaluatedPredicates));
        }
    }

    /** Matches, coverage and conditions supporting the remaining candidates. */
    public static final class Evaluation {

        private final GlobalIndexResult result;
        private final Set<Integer> contributingFieldIds;
        @Nullable private final List<Range> coveredRanges;
        private final boolean allPredicatesEvaluated;
        private final List<Predicate> evaluatedPredicates;

        Evaluation(
                GlobalIndexResult result,
                Collection<Integer> contributingFieldIds,
                @Nullable List<Range> coveredRanges,
                boolean allPredicatesEvaluated,
                Collection<Predicate> evaluatedPredicates) {
            this.result = result;
            this.allPredicatesEvaluated = allPredicatesEvaluated;
            this.evaluatedPredicates =
                    Collections.unmodifiableList(new ArrayList<>(evaluatedPredicates));
            this.coveredRanges =
                    coveredRanges == null
                            ? null
                            : Collections.unmodifiableList(new ArrayList<>(coveredRanges));
            this.contributingFieldIds =
                    Collections.unmodifiableSet(new HashSet<>(contributingFieldIds));
        }

        public GlobalIndexResult result() {
            return result;
        }

        @Nullable
        public List<Range> coveredRanges() {
            return coveredRanges;
        }

        /**
         * Whether every condition was evaluated or an AND was proven empty in the covered ranges.
         * This does not guarantee exact index matches.
         */
        public boolean allPredicatesEvaluated() {
            return allPredicatesEvaluated;
        }

        public Set<Integer> contributingFieldIds() {
            return contributingFieldIds;
        }

        /** Conditions contributing candidates; proven-empty branches are excluded. */
        public List<Predicate> evaluatedPredicates() {
            return evaluatedPredicates;
        }
    }

    /** Shared normalization for eager evaluation and metadata-only index planning. */
    public static List<Predicate> normalizedChildren(CompoundPredicate predicate) {
        return pruneRedundantIsNotNullForAnd(flattenChildren(predicate), predicate);
    }

    private static List<Predicate> flattenChildren(CompoundPredicate predicate) {
        List<Predicate> result = new ArrayList<>();
        Deque<Predicate> stack = new ArrayDeque<>(predicate.children());
        while (!stack.isEmpty()) {
            Predicate child = stack.pollFirst();
            if (child instanceof CompoundPredicate) {
                CompoundPredicate compound = (CompoundPredicate) child;
                if (compound.function().equals(predicate.function())) {
                    List<Predicate> grandChildren = compound.children();
                    for (int i = grandChildren.size() - 1; i >= 0; i--) {
                        stack.addFirst(grandChildren.get(i));
                    }
                    continue;
                }
            }
            result.add(child);
        }
        return result;
    }

    private static List<Predicate> pruneRedundantIsNotNullForAnd(
            List<Predicate> children, CompoundPredicate predicate) {
        if (predicate.function() instanceof Or
                || children.stream().noneMatch(GlobalIndexEvaluator::isIsNotNull)) {
            return children;
        }

        Set<String> required = new HashSet<>();
        for (Predicate child : children) {
            required.addAll(requiredNonNullFields(child));
        }
        children.removeIf(
                child ->
                        isIsNotNull(child)
                                && nullCheckField((LeafPredicate) child)
                                        .map(required::contains)
                                        .orElse(false));
        return children;
    }

    // A matching AND requires every term. An OR only guarantees fields required by every arm.
    private static Set<String> requiredNonNullFields(Predicate predicate) {
        if (predicate instanceof CompoundPredicate) {
            CompoundPredicate compound = (CompoundPredicate) predicate;
            boolean union = compound.function() instanceof Or;
            Set<String> fields = new HashSet<>();
            boolean first = true;
            for (Predicate child : flattenChildren(compound)) {
                Set<String> required = requiredNonNullFields(child);
                if (union && !first) {
                    fields.retainAll(required);
                } else {
                    fields.addAll(required);
                }
                if (union && fields.isEmpty()) {
                    break;
                }
                first = false;
            }
            return fields;
        }
        // IS NULL must never justify removing IS NOT NULL, nor can a guard justify itself.
        return isNullRejecting(predicate)
                ? nullCheckField((LeafPredicate) predicate)
                        .map(Collections::singleton)
                        .orElse(Collections.emptySet())
                : Collections.emptySet();
    }

    /** The array column known to be non-null for every row matching this leaf. */
    public static Optional<String> nonNullArrayField(LeafPredicate leaf) {
        return (isIsNotNull(leaf) || isNullRejecting(leaf))
                        && leaf.transform().outputType() instanceof ArrayType
                ? nullCheckField(leaf)
                : Optional.empty();
    }

    private static Optional<String> nullCheckField(LeafPredicate leaf) {
        if (leaf.transform() instanceof ArrayFieldTransform
                && (leaf.function() instanceof IsNotNull
                        || leaf.function() instanceof ArrayContains
                        || leaf.function() instanceof ArraysOverlap
                        || leaf.function() instanceof ArrayContainsAll)) {
            return Optional.of(((ArrayFieldTransform) leaf.transform()).fieldRef().name());
        }
        return leaf.fieldRefOptional().map(FieldRef::name);
    }

    private static boolean isIsNotNull(Predicate predicate) {
        return predicate instanceof LeafPredicate
                && ((LeafPredicate) predicate).function() instanceof IsNotNull;
    }

    /**
     * A predicate is null-rejecting when it cannot match a row whose tested field is null. Under
     * SQL three-valued logic every comparison/match predicate (=, &lt;&gt;, &lt;, &gt;, IN, NOT IN,
     * BETWEEN, LIKE, ...) and IS NaN reject null; only IS NULL accepts it (and IS NOT NULL is the
     * predicate we are deciding whether to prune). We whitelist by arity base class so future
     * comparison functions are covered automatically without re-introducing the IS NULL hazard.
     */
    private static boolean isNullRejecting(Predicate predicate) {
        if (!(predicate instanceof LeafPredicate)) {
            return false;
        }
        LeafFunction function = ((LeafPredicate) predicate).function();
        return function instanceof LeafBinaryFunction
                || function instanceof LeafNAryFunction
                || function instanceof LeafTernaryFunction
                || function instanceof BBoxIntersects
                || function instanceof IsNaN;
    }

    @Override
    public void close() {
        IOUtils.closeAllQuietly(
                indexReadersCache.values().stream()
                        .flatMap(Collection::stream)
                        .collect(Collectors.toList()));
    }
}
