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
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.serializer.InternalRowSerializer;
import org.apache.paimon.options.Options;
import org.apache.paimon.predicate.In;
import org.apache.paimon.predicate.LeafPredicate;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests {@link PrimaryKeySortedIndexBucketRouter}. */
class PrimaryKeySortedIndexBucketRouterTest {

    private static final int TOTAL_BUCKETS = 4;

    private final RowType rowType =
            RowType.of(
                    new DataField(0, "id", DataTypes.INT()),
                    new DataField(1, "tag", DataTypes.STRING()));
    private final RowType bucketKeyType = RowType.of(new DataField(0, "id", DataTypes.INT()));
    private final CoreOptions options = new CoreOptions(new Options());
    private final PredicateBuilder builder = new PredicateBuilder(rowType);
    private final PrimaryKeySortedIndexBucketRouter router =
            new PrimaryKeySortedIndexBucketRouter(options, rowType, bucketKeyType);

    @Test
    void testInIsNarrowedToLiteralsOfTheBucket() {
        int a0 = keyInBucket(0, 0);
        int b0 = keyInBucket(0, a0 + 1);
        int a1 = keyInBucket(1, 0);
        Predicate in = in(a0, a1, null, b0);

        assertThat(router.route(in, 0, TOTAL_BUCKETS)).isEqualTo(in(a0, b0));
        assertThat(router.route(in, 1, TOTAL_BUCKETS)).isEqualTo(in(a1));
        assertAlwaysFalse(router.route(in, emptyBucket(a0, b0, a1), TOTAL_BUCKETS));

        Predicate allInBucket0 = in(a0, b0);
        assertThat(router.route(allInBucket0, 0, TOTAL_BUCKETS)).isSameAs(allInBucket0);
    }

    @Test
    void testShortInListAsOrOfEquals() {
        int a0 = keyInBucket(0, 0);
        int b0 = keyInBucket(0, a0 + 1);
        int a1 = keyInBucket(1, 0);
        // PredicateBuilder turns IN lists of at most 20 literals into OR of EQUAL
        Predicate in = builder.in(0, Arrays.asList(a0, a1, b0));

        assertThat(router.route(in, 0, TOTAL_BUCKETS))
                .isEqualTo(PredicateBuilder.or(builder.equal(0, a0), builder.equal(0, b0)));
        assertThat(router.route(in, 1, TOTAL_BUCKETS)).isEqualTo(builder.equal(0, a1));
        assertAlwaysFalse(router.route(in, emptyBucket(a0, b0, a1), TOTAL_BUCKETS));
    }

    @Test
    void testEqualAndNullLiteral() {
        int a0 = keyInBucket(0, 0);
        Predicate equal = builder.equal(0, a0);

        assertThat(router.route(equal, 0, TOTAL_BUCKETS)).isSameAs(equal);
        assertAlwaysFalse(router.route(equal, 1, TOTAL_BUCKETS));
        assertAlwaysFalse(router.route(in((Object) null), 0, TOTAL_BUCKETS));
    }

    @Test
    void testCompoundPredicates() {
        int a0 = keyInBucket(0, 0);
        int a1 = keyInBucket(1, 0);
        Predicate tag = builder.equal(1, BinaryString.fromString("x"));

        Predicate and = PredicateBuilder.and(in(a0, a1), tag);
        assertThat(router.route(and, 0, TOTAL_BUCKETS))
                .isEqualTo(PredicateBuilder.and(in(a0), tag));
        assertAlwaysFalse(router.route(and, emptyBucket(a0, a1), TOTAL_BUCKETS));

        Predicate or = PredicateBuilder.or(builder.equal(0, a1), tag);
        assertThat(router.route(or, 0, TOTAL_BUCKETS)).isEqualTo(tag);
        assertThat(router.route(or, 1, TOTAL_BUCKETS)).isSameAs(or);

        Predicate nonKey = PredicateBuilder.or(tag, builder.greaterThan(0, a0));
        assertThat(router.route(nonKey, 0, TOTAL_BUCKETS)).isSameAs(nonKey);
    }

    @Test
    void testLargeInIsPartitionedAcrossBuckets() {
        Object[] keys = new Object[1000];
        for (int i = 0; i < keys.length; i++) {
            keys[i] = i;
        }
        Predicate in = in(keys);
        // the same leaf routed under two bucket counts must not reuse the other's grouping
        for (int totalBuckets : new int[] {TOTAL_BUCKETS, 7}) {
            List<Object> routedKeys = new ArrayList<>();
            for (int bucket = 0; bucket < totalBuckets; bucket++) {
                Predicate routed = router.route(in, bucket, totalBuckets);
                if (PrimaryKeySortedIndexBucketRouter.isAlwaysFalse(routed)) {
                    continue;
                }
                for (Object key : ((LeafPredicate) routed).literals()) {
                    assertThat(bucket((Integer) key, totalBuckets)).isEqualTo(bucket);
                    routedKeys.add(key);
                }
            }
            assertThat(routedKeys).containsExactlyInAnyOrder(keys);
        }
    }

    private static Predicate in(Object... literals) {
        return new LeafPredicate(In.INSTANCE, DataTypes.INT(), 0, "id", Arrays.asList(literals));
    }

    private static void assertAlwaysFalse(Predicate predicate) {
        assertThat(PrimaryKeySortedIndexBucketRouter.isAlwaysFalse(predicate)).isTrue();
    }

    private int bucket(int key) {
        return bucket(key, TOTAL_BUCKETS);
    }

    private int bucket(int key, int totalBuckets) {
        return BucketFunction.create(options, bucketKeyType)
                .bucket(
                        new InternalRowSerializer(bucketKeyType).toBinaryRow(GenericRow.of(key)),
                        totalBuckets);
    }

    private int keyInBucket(int bucket, int from) {
        for (int key = from; ; key++) {
            if (bucket(key) == bucket) {
                return key;
            }
        }
    }

    private int emptyBucket(int... keys) {
        for (int bucket = 0; bucket < TOTAL_BUCKETS; bucket++) {
            int candidate = bucket;
            if (Arrays.stream(keys).noneMatch(key -> bucket(key) == candidate)) {
                return bucket;
            }
        }
        throw new IllegalStateException("All buckets are used.");
    }
}
