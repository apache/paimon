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
import org.apache.paimon.bucket.BucketFunction;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.serializer.InternalRowSerializer;
import org.apache.paimon.predicate.AlwaysFalse;
import org.apache.paimon.predicate.And;
import org.apache.paimon.predicate.CompoundPredicate;
import org.apache.paimon.predicate.Equal;
import org.apache.paimon.predicate.FieldRef;
import org.apache.paimon.predicate.In;
import org.apache.paimon.predicate.LeafPredicate;
import org.apache.paimon.predicate.Or;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.types.RowType;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.apache.paimon.utils.Preconditions.checkArgument;

/**
 * Narrows {@code EQUAL} and {@code IN} literals on a single-column bucket key to the literals that
 * can occur in one bucket, so a sorted index is not probed for keys that hash to other buckets.
 *
 * <p>Buckets are computed in the same way as {@code BucketSelector}. Instances are not thread-safe
 * and are meant to be used for one scan plan.
 */
final class PrimaryKeySortedIndexBucketRouter {

    private final int bucketKeyIndex;
    private final BucketFunction bucketFunction;
    private final InternalRowSerializer serializer;
    // literals of each bucket-key leaf grouped by bucket, so routing one leaf to every bucket is
    // O(N + B) instead of O(N * B); identity keys avoid hashing large literal lists
    private final Map<LeafPredicate, Map<Integer, Map<Integer, List<Object>>>> literalsByBucket =
            new IdentityHashMap<>();

    PrimaryKeySortedIndexBucketRouter(CoreOptions options, RowType rowType, RowType bucketKeyType) {
        checkArgument(
                bucketKeyType.getFieldCount() == 1,
                "Bucket routing requires a single bucket key, but found %s.",
                bucketKeyType.getFieldNames());
        this.bucketKeyIndex = rowType.getFieldIndex(bucketKeyType.getFieldNames().get(0));
        this.bucketFunction = BucketFunction.create(options, bucketKeyType);
        this.serializer = new InternalRowSerializer(bucketKeyType);
    }

    /** Returns the predicate for rows in {@code bucket}; always-false if none can match. */
    Predicate route(Predicate predicate, int bucket, int totalBuckets) {
        if (predicate instanceof CompoundPredicate) {
            CompoundPredicate compound = (CompoundPredicate) predicate;
            boolean and = compound.function().equals(And.INSTANCE);
            if (!and && !compound.function().equals(Or.INSTANCE)) {
                return predicate;
            }
            List<Predicate> children = new ArrayList<>();
            boolean changed = false;
            for (Predicate child : compound.children()) {
                Predicate routed = route(child, bucket, totalBuckets);
                changed |= routed != child;
                children.add(routed);
            }
            if (!changed) {
                return predicate;
            }
            // and/or fold always-false children away or short-circuit to always-false
            return and ? PredicateBuilder.and(children) : PredicateBuilder.or(children);
        }
        if (!(predicate instanceof LeafPredicate)) {
            return predicate;
        }
        LeafPredicate leaf = (LeafPredicate) predicate;
        Optional<FieldRef> fieldRef = leaf.fieldRefOptional();
        boolean in = leaf.function().equals(In.INSTANCE);
        if (!fieldRef.isPresent()
                || fieldRef.get().index() != bucketKeyIndex
                || !(in || leaf.function().equals(Equal.INSTANCE))) {
            return predicate;
        }
        List<Object> literals =
                literalsByBucket(leaf, totalBuckets).getOrDefault(bucket, Collections.emptyList());
        if (literals.isEmpty()) {
            return PredicateBuilder.alwaysFalse();
        }
        if (literals.size() == leaf.literals().size()) {
            return predicate;
        }
        return new LeafPredicate(leaf.transform(), In.INSTANCE, literals);
    }

    static boolean isAlwaysFalse(Predicate predicate) {
        return predicate instanceof LeafPredicate
                && ((LeafPredicate) predicate).function().equals(AlwaysFalse.INSTANCE);
    }

    private Map<Integer, List<Object>> literalsByBucket(LeafPredicate leaf, int totalBuckets) {
        return literalsByBucket
                .computeIfAbsent(leaf, ignored -> new HashMap<>())
                .computeIfAbsent(
                        totalBuckets,
                        ignored -> {
                            Map<Integer, List<Object>> grouped = new HashMap<>();
                            for (Object literal : leaf.literals()) {
                                if (literal != null) {
                                    int bucket =
                                            bucketFunction.bucket(
                                                    serializer.toBinaryRow(GenericRow.of(literal)),
                                                    totalBuckets);
                                    grouped.computeIfAbsent(bucket, k -> new ArrayList<>())
                                            .add(literal);
                                }
                            }
                            return grouped;
                        });
    }
}
