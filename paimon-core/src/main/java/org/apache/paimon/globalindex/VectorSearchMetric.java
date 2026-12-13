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

import org.apache.paimon.predicate.VectorDistanceRange;

import java.io.IOException;
import java.util.Locale;

/** Common numerical semantics for vector search metrics. */
public final class VectorSearchMetric {

    private VectorSearchMetric() {}

    public static String normalize(String metric) {
        return metric.toLowerCase(Locale.ROOT).replace('-', '_');
    }

    public static boolean isSupported(String metric) {
        if (metric == null) {
            return false;
        }
        String normalized = normalize(metric);
        return "l2".equals(normalized)
                || "cosine".equals(normalized)
                || "inner_product".equals(normalized);
    }

    /** Returns a higher-is-better score for exact vector search. */
    public static float computeScore(float[] query, float[] stored, String metric) {
        if ("l2".equals(metric)) {
            return 1.0f / (1.0f + squaredL2(query, stored));
        } else if ("cosine".equals(metric)) {
            return cosineSimilarity(query, stored);
        } else if ("inner_product".equals(metric)) {
            return innerProduct(query, stored);
        }
        throw unknownMetric(metric);
    }

    /** Returns a lower-is-better distance for exact vector search. */
    public static float computeDistance(float[] query, float[] stored, String metric) {
        if ("l2".equals(metric)) {
            return squaredL2(query, stored);
        } else if ("cosine".equals(metric)) {
            return cosineDistance(cosineSimilarity(query, stored));
        } else if ("inner_product".equals(metric)) {
            return -innerProduct(query, stored);
        }
        throw unknownMetric(metric);
    }

    /** Converts a standardized higher-is-better index score to a lower-is-better distance. */
    public static float scoreToDistance(float score, String metric) {
        if ("l2".equals(metric)) {
            return 1.0f / score - 1.0f;
        } else if ("cosine".equals(metric)) {
            return cosineDistance(score);
        } else if ("inner_product".equals(metric)) {
            return -score;
        }
        throw unknownMetric(metric);
    }

    /**
     * Evaluates one exact range candidate in a single vector pass. Returns the higher-is-better
     * score when the row matches {@code range}, or {@link Float#NaN} when excluded. Throws {@link
     * IOException} if float evaluation overflows without a finite L2 upper bound that proves the
     * row lies outside the range, matching the native range search policy.
     */
    public static float evaluateRangeScore(
            float[] query, float[] stored, String metric, VectorDistanceRange range, long rowId)
            throws IOException {
        if ("l2".equals(metric)) {
            float squared = squaredL2(query, stored);
            if (!Float.isFinite(squared)) {
                Double max = range.maxDistance();
                if (max != null && max < Float.MAX_VALUE && squared == Float.POSITIVE_INFINITY) {
                    return Float.NaN;
                }
                throw nonFiniteDistance(squared, rowId);
            }
            return range.contains(squared) ? 1.0f / (1.0f + squared) : Float.NaN;
        } else if ("cosine".equals(metric)) {
            float similarity = cosineSimilarity(query, stored);
            float distance = cosineDistance(similarity);
            if (!Float.isFinite(distance)) {
                throw nonFiniteDistance(distance, rowId);
            }
            return range.contains(distance) ? similarity : Float.NaN;
        } else if ("inner_product".equals(metric)) {
            float dot = innerProduct(query, stored);
            float distance = -dot;
            if (!Float.isFinite(distance)) {
                throw nonFiniteDistance(distance, rowId);
            }
            return range.contains(distance) ? dot : Float.NaN;
        }
        throw unknownMetric(metric);
    }

    private static IOException nonFiniteDistance(float distance, long rowId) {
        return new IOException(
                "Non-finite vector distance " + distance + " computed for row " + rowId);
    }

    private static float squaredL2(float[] query, float[] stored) {
        float squared = 0;
        for (int i = 0; i < query.length; i++) {
            float delta = query[i] - stored[i];
            squared += delta * delta;
        }
        return squared;
    }

    private static float cosineSimilarity(float[] query, float[] stored) {
        float dot = 0;
        float queryNorm = 0;
        float storedNorm = 0;
        for (int i = 0; i < query.length; i++) {
            dot += query[i] * stored[i];
            queryNorm += query[i] * query[i];
            storedNorm += stored[i] * stored[i];
        }
        float denominator = (float) (Math.sqrt(queryNorm) * Math.sqrt(storedNorm));
        if (queryNorm >= Float.MIN_NORMAL
                && storedNorm >= Float.MIN_NORMAL
                && denominator >= Float.MIN_NORMAL
                && Float.isFinite(denominator)
                && Float.isFinite(dot)) {
            return dot / denominator;
        }

        // Squaring float coordinates can overflow or erase a nonzero vector's norm.
        double wideDot = 0;
        double wideQueryNorm = 0;
        double wideStoredNorm = 0;
        for (int i = 0; i < query.length; i++) {
            double q = query[i];
            double s = stored[i];
            wideDot += q * s;
            wideQueryNorm += q * q;
            wideStoredNorm += s * s;
        }
        double wideDenominator = Math.sqrt(wideQueryNorm) * Math.sqrt(wideStoredNorm);
        return wideDenominator == 0 ? 0 : (float) (wideDot / wideDenominator);
    }

    private static float innerProduct(float[] query, float[] stored) {
        float dot = 0;
        for (int i = 0; i < query.length; i++) {
            dot += query[i] * stored[i];
        }
        return dot;
    }

    private static float cosineDistance(float similarity) {
        return 1.0f - Math.max(-1.0f, Math.min(1.0f, similarity));
    }

    private static IllegalArgumentException unknownMetric(String metric) {
        return new IllegalArgumentException("Unknown vector search metric: " + metric);
    }
}
