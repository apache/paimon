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

import org.apache.paimon.utils.RoaringNavigableMap64;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.Map;

import static org.apache.paimon.utils.Preconditions.checkArgument;
import static org.apache.paimon.utils.Preconditions.checkNotNull;

/** A batch of single-vector queries sharing a distance range, index options and row filter. */
public final class BatchVectorRangeSearch {

    public static final int CHUNK_SIZE = 4096;

    private final float[][] vectors;
    private final VectorDistanceRange distanceRange;
    private final Map<String, String> options;
    @Nullable private final RoaringNavigableMap64 includeRowIds;

    public BatchVectorRangeSearch(
            float[][] vectors,
            VectorDistanceRange distanceRange,
            Map<String, String> options,
            @Nullable RoaringNavigableMap64 includeRowIds) {
        checkArgument(vectors.length > 0, "Vector query batch must not be empty.");
        this.vectors = vectors;
        this.distanceRange = checkNotNull(distanceRange, "Vector distance range must be set.");
        this.options = options;
        this.includeRowIds = includeRowIds;
    }

    public float[][] vectors() {
        return vectors;
    }

    public VectorDistanceRange distanceRange() {
        return distanceRange;
    }

    public Map<String, String> options() {
        return options;
    }

    @Nullable
    public RoaringNavigableMap64 includeRowIds() {
        return includeRowIds;
    }

    public BatchVectorRangeSearch offsetRange(long from, long to) {
        return includeRowIds == null
                ? this
                : new BatchVectorRangeSearch(
                        vectors,
                        distanceRange,
                        options,
                        VectorSearchUtils.offsetRowIds(includeRowIds, from, to));
    }

    /** Receives up to {@link #CHUNK_SIZE} hits with the distances used for range membership. */
    @FunctionalInterface
    public interface DistanceConsumer {

        void accept(int queryIndex, long[] rowIds, float[] distances) throws IOException;
    }

    /** Receives owned columns for up to {@link #CHUNK_SIZE} hits of the given query. */
    @FunctionalInterface
    public interface Consumer {

        void accept(int queryIndex, long[] rowIds, float[] scores) throws IOException;
    }
}
