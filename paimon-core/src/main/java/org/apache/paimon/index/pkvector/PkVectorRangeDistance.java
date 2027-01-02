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

package org.apache.paimon.index.pkvector;

import java.io.IOException;
import java.util.Arrays;

/** Float distances for uncovered rows, following the IVF-Flat range kernels. */
final class PkVectorRangeDistance {

    private static final String ARCH = System.getProperty("os.arch");
    private static final boolean NEON = "aarch64".equals(ARCH) || "arm64".equals(ARCH);
    private static final boolean SIMD = NEON || "amd64".equals(ARCH) || "x86_64".equals(ARCH);

    private final float[][] queries;
    private final boolean l2;
    private final boolean cosine;
    private final float[] queryNorms;
    private final float[] lanes = new float[8];
    private float storedNorm;

    PkVectorRangeDistance(float[][] queries, String metric) throws IOException {
        this.l2 = "l2".equals(metric);
        this.cosine = "cosine".equals(metric);
        this.queries = queries.clone();
        this.queryNorms = new float[queries.length];
        if (cosine) {
            for (int i = 0; i < queries.length; i++) {
                this.queries[i] = queries[i].clone();
                queryNorms[i] = normalize(this.queries[i], true);
            }
        }
    }

    void prepare(float[] stored) throws IOException {
        if (cosine) {
            storedNorm = normalize(stored, false);
        }
    }

    float compute(int query, float[] stored) {
        float value = accumulate(queries[query], stored, l2);
        if (cosine) {
            float denominator = queryNorms[query] * storedNorm;
            float distance = denominator > 0 ? 1F - value / denominator : 1F;
            return Math.max(0F, Math.min(2F, distance));
        }
        return l2 ? value : -value;
    }

    // IVF-Flat normalizes in float before computing cosine, then measures the rounded
    // vectors' norms again. Dividing the original dot product by the norms can move a hit
    // across an inclusive endpoint.
    private float normalize(float[] vector, boolean query) throws IOException {
        float norm = (float) Math.sqrt(accumulate(vector, vector, false));
        // IVF-Flat rejects overflowing query norms. At index build time, finite stored
        // components with an overflowing norm are scaled by 1 / +infinity and become zero.
        if (!Float.isFinite(norm) && (query || !allFinite(vector))) {
            throw new IOException("Non-finite cosine vector norm in range search.");
        }
        if (norm > 0) {
            float scale = 1F / norm;
            for (int i = 0; i < vector.length; i++) {
                vector[i] *= scale;
            }
        }
        return (float) Math.sqrt(accumulate(vector, vector, false));
    }

    private static boolean allFinite(float[] vector) {
        for (float value : vector) {
            if (!Float.isFinite(value)) {
                return false;
            }
        }
        return true;
    }

    // Match paimon-vector-index's eight independent float accumulators and scalar tail.
    // AVX2 and NEON reduce their four partial sums in different orders.
    private float accumulate(float[] a, float[] b, boolean squaredL2) {
        int i = 0;
        float result = 0;
        if (SIMD && a.length >= 8) {
            Arrays.fill(lanes, 0F);
            for (; i <= a.length - 8; i += 8) {
                for (int j = 0; j < 8; j++) {
                    lanes[j] += term(a[i + j], b[i + j], squaredL2);
                }
            }
            float x = lanes[0] + lanes[4];
            float y = lanes[1] + lanes[5];
            float z = lanes[2] + lanes[6];
            float w = lanes[3] + lanes[7];
            result = NEON ? (x + y) + (z + w) : (x + z) + (y + w);
        }
        for (; i < a.length; i++) {
            result += term(a[i], b[i], squaredL2);
        }
        return result;
    }

    private static float term(float a, float b, boolean squaredL2) {
        if (squaredL2) {
            float delta = a - b;
            return delta * delta;
        }
        return a * b;
    }
}
