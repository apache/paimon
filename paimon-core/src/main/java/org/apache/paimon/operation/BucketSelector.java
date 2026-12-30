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
import org.apache.paimon.CoreOptions.BucketFunctionType;
import org.apache.paimon.bucket.BucketFunction;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.serializer.InternalRowSerializer;
import org.apache.paimon.manifest.ManifestBucketFilter;
import org.apache.paimon.predicate.Equal;
import org.apache.paimon.predicate.FieldRef;
import org.apache.paimon.predicate.In;
import org.apache.paimon.predicate.LeafPredicate;
import org.apache.paimon.predicate.PartitionValuePredicateVisitor;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.BiFilter;

import org.apache.paimon.shade.guava30.com.google.common.collect.ImmutableSet;

import javax.annotation.Nullable;
import javax.annotation.concurrent.ThreadSafe;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;
import java.util.stream.Collectors;

import static org.apache.paimon.predicate.PredicateBuilder.and;
import static org.apache.paimon.predicate.PredicateBuilder.pickTransformFieldMapping;
import static org.apache.paimon.predicate.PredicateBuilder.splitAnd;
import static org.apache.paimon.predicate.PredicateBuilder.splitOr;

/** Selector to select bucket from {@link Predicate}. */
@ThreadSafe
public class BucketSelector implements ManifestBucketFilter {

    public static final int MAX_VALUES = 1000;

    private final CoreOptions coreOptions;
    private final RowType rowType;
    private final RowType partitionType;
    private final RowType bucketKeyType;
    private final Predicate predicate;
    @Nullable private final Predicate keyFilter;
    // The same key predicate can be routed once per bucket count across partitions.
    private final Map<Integer, Map<Integer, Predicate>> filtersByBucketCount;
    private final Map<BinaryRow, Optional<PartitionSelector>> partitionSelectors;
    private final Optional<PartitionSelector> manifestSelector;

    /**
     * @deprecated Use {@link #BucketSelector(Predicate, CoreOptions, RowType, RowType, RowType)} so
     *     custom bucket function providers are preserved.
     */
    @Deprecated
    public BucketSelector(
            Predicate predicate,
            BucketFunctionType bucketFunctionType,
            RowType rowType,
            RowType partitionType,
            RowType bucketKeyType) {
        this(
                predicate,
                new CoreOptions(
                        Collections.singletonMap(
                                CoreOptions.BUCKET_FUNCTION_TYPE.key(),
                                bucketFunctionType.toString())),
                rowType,
                partitionType,
                bucketKeyType);
    }

    public BucketSelector(
            Predicate predicate,
            CoreOptions coreOptions,
            RowType rowType,
            RowType partitionType,
            RowType bucketKeyType) {
        this(predicate, coreOptions, rowType, partitionType, bucketKeyType, null);
    }

    BucketSelector(
            Predicate predicate,
            CoreOptions coreOptions,
            RowType rowType,
            RowType partitionType,
            RowType bucketKeyType,
            @Nullable Predicate keyFilter) {
        this.keyFilter = keyFilter;
        this.filtersByBucketCount =
                keyFilter == null ? Collections.emptyMap() : new ConcurrentHashMap<>();
        this.predicate = predicate;
        this.coreOptions = coreOptions;
        this.rowType = rowType;
        this.partitionType = partitionType;
        this.bucketKeyType = bucketKeyType;
        this.partitionSelectors = new ConcurrentHashMap<>();
        this.manifestSelector = createPartitionSelectorFromPredicate(predicate);
    }

    @Override
    public boolean test(BinaryRow partition, Integer bucket, Integer numBucket) {
        if (bucket == null || bucket < 0 || numBucket == null || numBucket <= 0) {
            // Postpone buckets (negative, see BucketMode#POSTPONE_BUCKET) hold pending rows
            // whose bucket is not yet assigned, so bucket keys cannot prune them; the same
            // guard mayContain applies at the manifest level. A non-positive bucket count
            // carries no bucket information either.
            return true;
        }
        return partitionSelectors
                .computeIfAbsent(partition, this::createPartitionSelector)
                .map(selector -> selector.test(bucket, numBucket))
                .orElse(true);
    }

    @Override
    public boolean mayContain(int minBucket, int maxBucket, int totalBuckets) {
        if (minBucket < 0 || maxBucket < minBucket || totalBuckets <= 0) {
            return true;
        }
        return manifestSelector
                .map(selector -> selector.mayContain(minBucket, maxBucket, totalBuckets))
                .orElse(true);
    }

    Predicate keyFilterForBucket(int bucket, int totalBuckets, Predicate fallback) {
        Map<Integer, Predicate> filters = filtersByBucketCount.get(totalBuckets);
        return filters == null ? fallback : filters.getOrDefault(bucket, fallback);
    }

    private Optional<PartitionSelector> createPartitionSelector(BinaryRow partition) {
        Optional<Predicate> partRemoved =
                predicate.visit(
                        new PartitionValuePredicateVisitor(rowType, partitionType, partition));
        if (!partRemoved.isPresent()) {
            return Optional.empty();
        }

        return createPartitionSelectorFromPredicate(partRemoved.get());
    }

    private Optional<PartitionSelector> createPartitionSelectorFromPredicate(
            Predicate sourcePredicate) {
        List<Predicate> bucketFilters =
                pickTransformFieldMapping(
                        splitAnd(sourcePredicate),
                        rowType.getFieldNames(),
                        bucketKeyType.getFieldNames());
        if (bucketFilters.isEmpty()) {
            return Optional.empty();
        }

        return createPartitionSelector(and(bucketFilters));
    }

    private Optional<PartitionSelector> createPartitionSelector(Predicate bucketPredicate) {
        @SuppressWarnings("unchecked")
        List<Object>[] bucketValues = new List[bucketKeyType.getFieldCount()];

        // Factory discovery is cached by ClassLoader; functions need not be safe to share
        // across concurrent partition selectors.
        BucketFunction bucketFunction = BucketFunction.create(coreOptions, bucketKeyType);

        List<Predicate> conjuncts = splitAnd(bucketPredicate);
        nextAnd:
        for (Predicate andPredicate : conjuncts) {
            Integer reference = null;
            List<Object> values = new ArrayList<>();
            for (Predicate orPredicate : splitOr(andPredicate)) {
                if (orPredicate instanceof LeafPredicate) {
                    LeafPredicate leaf = (LeafPredicate) orPredicate;
                    Optional<FieldRef> fieldRefOptional = leaf.fieldRefOptional();
                    if (fieldRefOptional.isPresent()) {
                        FieldRef fieldRef = fieldRefOptional.get();
                        if (reference == null || reference == fieldRef.index()) {
                            reference = fieldRef.index();
                            if (leaf.function().equals(Equal.INSTANCE)
                                    || leaf.function().equals(In.INSTANCE)) {
                                values.addAll(
                                        leaf.literals().stream()
                                                .filter(Objects::nonNull)
                                                .collect(Collectors.toList()));
                                continue;
                            }
                        }
                    }
                }

                // failed, go to next predicate
                continue nextAnd;
            }
            if (reference != null) {
                if (bucketValues[reference] != null) {
                    // Same field appears in multiple AND branches,
                    // compute intersection to narrow down possible values
                    bucketValues[reference].retainAll(new HashSet<>(values));
                    if (bucketValues[reference].isEmpty()) {
                        // Empty intersection: contradictory conditions, no match
                        return Optional.empty();
                    }
                } else {
                    bucketValues[reference] = values;
                }
            }
        }

        int rowCount = 1;
        for (List<Object> values : bucketValues) {
            if (values == null) {
                return Optional.empty();
            }

            rowCount *= values.size();
            if (rowCount > MAX_VALUES) {
                return Optional.empty();
            }
        }

        InternalRowSerializer serializer = new InternalRowSerializer(bucketKeyType);
        List<BinaryRow> bucketKeys = new ArrayList<>();
        assembleRows(
                bucketValues,
                columns ->
                        bucketKeys.add(
                                serializer.toBinaryRow(GenericRow.of(columns.toArray())).copy()),
                new ArrayList<>(),
                0);

        // Only replace a complete single-key IN (or its equivalent OR of equalities).
        boolean route =
                keyFilter != null
                        && bucketValues.length == 1
                        && rowCount > 1
                        && conjuncts.size() == 1
                        && keyFilter.equals(bucketPredicate);
        return Optional.of(
                new PartitionSelector(bucketKeys, bucketFunction, route ? bucketValues[0] : null));
    }

    private static void assembleRows(
            List<Object>[] rowValues,
            Consumer<List<Object>> consumer,
            List<Object> stack,
            int columnIndex) {
        List<Object> columnValues = rowValues[columnIndex];
        for (Object value : columnValues) {
            stack.add(value);
            if (columnIndex == rowValues.length - 1) {
                // last column, consume row
                consumer.accept(stack);
            } else {
                assembleRows(rowValues, consumer, stack, columnIndex + 1);
            }
            stack.remove(stack.size() - 1);
        }
    }

    @ThreadSafe
    private class PartitionSelector implements BiFilter<Integer, Integer> {

        private final List<BinaryRow> bucketKeys;

        private final BucketFunction bucketFunction;

        private final Map<Integer, Set<Integer>> buckets = new ConcurrentHashMap<>();

        @Nullable private final List<Object> literals;

        private PartitionSelector(
                List<BinaryRow> bucketKeys,
                BucketFunction bucketFunction,
                @Nullable List<Object> literals) {
            this.literals = literals;
            this.bucketKeys = bucketKeys;
            this.bucketFunction = bucketFunction;
        }

        @Override
        public boolean test(Integer bucket, Integer numBucket) {
            return buckets.computeIfAbsent(numBucket, this::createBucketSet).contains(bucket);
        }

        // Different bucket counts can miss the cache concurrently. The provider function is
        // confined to this selector, but is not required to support overlapping calls.
        private synchronized Set<Integer> createBucketSet(int numBucket) {
            if (literals != null && numBucket > 1) {
                return filtersByBucketCount
                        .computeIfAbsent(numBucket, this::groupKeyFilters)
                        .keySet();
            }
            ImmutableSet.Builder<Integer> builder = new ImmutableSet.Builder<>();
            for (BinaryRow key : bucketKeys) {
                builder.add(bucketFunction.bucket(key, numBucket));
            }
            return builder.build();
        }

        private Map<Integer, Predicate> groupKeyFilters(int numBucket) {
            // For a single field, assembleRows preserves literal order.
            Map<Integer, List<Object>> grouped = new HashMap<>();
            for (int i = 0; i < bucketKeys.size(); i++) {
                int bucket = bucketFunction.bucket(bucketKeys.get(i), numBucket);
                grouped.computeIfAbsent(bucket, k -> new ArrayList<>()).add(literals.get(i));
            }
            PredicateBuilder builder = new PredicateBuilder(bucketKeyType);
            Map<Integer, Predicate> filters = new HashMap<>();
            grouped.forEach((bucket, values) -> filters.put(bucket, builder.in(0, values)));
            return filters;
        }

        private boolean mayContain(int minBucket, int maxBucket, int totalBuckets) {
            for (Integer bucket : buckets.computeIfAbsent(totalBuckets, this::createBucketSet)) {
                if (bucket >= minBucket && bucket <= maxBucket) {
                    return true;
                }
            }
            return false;
        }
    }
}
