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

package org.apache.paimon.predicate;

import javax.annotation.Nullable;

import java.io.Serializable;

import static org.apache.paimon.utils.Preconditions.checkArgument;

/** Inclusive range in the distance units of the vector index metric. */
public final class VectorDistanceRange implements Serializable {

    private static final long serialVersionUID = 1L;

    @Nullable private final Double minDistance;
    @Nullable private final Double maxDistance;

    private VectorDistanceRange(@Nullable Double minDistance, @Nullable Double maxDistance) {
        checkArgument(
                minDistance == null || Double.isFinite(minDistance),
                "Minimum vector distance must be finite.");
        checkArgument(
                maxDistance == null || Double.isFinite(maxDistance),
                "Maximum vector distance must be finite.");
        checkArgument(
                minDistance == null || maxDistance == null || minDistance <= maxDistance,
                "Minimum vector distance must not exceed maximum vector distance.");
        this.minDistance = minDistance;
        this.maxDistance = maxDistance;
    }

    /** Matches distances less than or equal to the given finite bound. */
    public static VectorDistanceRange atMost(double maxDistance) {
        return new VectorDistanceRange(null, maxDistance);
    }

    /** Matches distances greater than or equal to the given finite bound. */
    public static VectorDistanceRange atLeast(double minDistance) {
        return new VectorDistanceRange(minDistance, null);
    }

    /** Matches distances between the two finite bounds, including both endpoints. */
    public static VectorDistanceRange closed(double minDistance, double maxDistance) {
        return new VectorDistanceRange(minDistance, maxDistance);
    }

    /** Returns the inclusive minimum distance, or null if unbounded below. */
    @Nullable
    public Double minDistance() {
        return minDistance;
    }

    /** Returns the inclusive maximum distance, or null if unbounded above. */
    @Nullable
    public Double maxDistance() {
        return maxDistance;
    }

    /** Tests whether the finite distance satisfies both bounds. */
    public boolean contains(float distance) {
        return Float.isFinite(distance)
                && (minDistance == null || distance >= minDistance)
                && (maxDistance == null || distance <= maxDistance);
    }
}
