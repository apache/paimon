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

import java.io.Serializable;

import static org.apache.paimon.utils.Preconditions.checkArgument;

/** Threshold for matching rows in a vector range search. */
public final class VectorRangeThreshold implements Serializable {

    private static final long serialVersionUID = 1L;

    private final double maxDistance;

    private VectorRangeThreshold(double maxDistance) {
        this.maxDistance = maxDistance;
    }

    /** Matches distances at most the given finite bound in the index metric's distance units. */
    public static VectorRangeThreshold maxDistance(double maxDistance) {
        checkArgument(Double.isFinite(maxDistance), "Maximum vector distance must be finite.");
        return new VectorRangeThreshold(maxDistance);
    }

    /** Returns the inclusive maximum distance. */
    public double maxDistance() {
        return maxDistance;
    }
}
