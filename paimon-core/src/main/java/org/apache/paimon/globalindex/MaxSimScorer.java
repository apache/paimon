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

import org.apache.paimon.data.InternalArray;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.utils.IntArrayList;

import javax.annotation.Nullable;

import java.util.Arrays;

/**
 * Scores complete embedding lists in one raw-data scan.
 *
 * <p>Instances reuse internal scratch buffers ({@code storedBuffer}, {@code maxima}) and are not
 * thread-safe.
 */
public final class MaxSimScorer {

    private final InternalArray.ElementGetter childGetter;
    private final double[][] normalizedQueries;
    private final int dimension;
    private final double[] storedBuffer;
    private final double[] maxima;

    public MaxSimScorer(ArrayType column, float[][] queries) {
        if (queries == null || queries.length == 0) {
            throw new IllegalArgumentException(
                    "A multivector query requires at least one non-empty vector.");
        }
        float[] first = queries[0];
        if (first == null || first.length == 0) {
            throw new IllegalArgumentException(
                    "A multivector query requires at least one non-empty vector.");
        }
        this.dimension = first.length;
        VectorIndexUtils.validateQueryDimension(column, this.dimension);
        this.childGetter = InternalArray.createElementGetter(column.getElementType());
        this.normalizedQueries = new double[queries.length][this.dimension];
        this.storedBuffer = new double[this.dimension];
        this.maxima = new double[queries.length];
        for (int i = 0; i < queries.length; i++) {
            float[] query = i == 0 ? first : queries[i];
            if (query == null || query.length != this.dimension) {
                throw new IllegalArgumentException("Multivector query dimensions must match.");
            }
            double[] target = normalizedQueries[i];
            double squared = 0;
            for (int d = 0; d < this.dimension; d++) {
                float value = query[d];
                if (!Float.isFinite(value)) {
                    throw new IllegalArgumentException(
                            "Multivector query coordinates must be finite.");
                }
                target[d] = value;
                squared += (double) value * value;
            }
            if (squared > 0) {
                double invNorm = 1.0 / Math.sqrt(squared);
                for (int d = 0; d < this.dimension; d++) {
                    target[d] *= invNorm;
                }
            } else {
                Arrays.fill(target, 0.0);
            }
        }
    }

    /** Returns negative infinity when the row contains no embeddings. */
    public float score(InternalArray children) {
        bestMatches(children, null, maxima);
        double sum = 0;
        for (double value : maxima) {
            sum += value;
        }
        return (float) sum;
    }

    /** Writes each selected query's best cosine in selection order. Null selects all queries. */
    public void bestMatches(
            InternalArray children, @Nullable IntArrayList selected, double[] scores) {
        int count = selected == null ? normalizedQueries.length : selected.size();
        Arrays.fill(scores, 0, count, Double.NEGATIVE_INFINITY);
        for (int j = 0; j < children.size(); j++) {
            if (children.isNullAt(j)) {
                continue;
            }
            double storedNorm = readAndNormStored(childGetter.getElementOrNull(children, j));
            double invStoredNorm = storedNorm == 0 ? 0.0 : 1.0 / storedNorm;
            for (int pos = 0; pos < count; pos++) {
                int i = selected == null ? pos : selected.get(pos);
                double[] query = normalizedQueries[i];
                double dot = 0;
                for (int d = 0; d < dimension; d++) {
                    dot += query[d] * storedBuffer[d];
                }
                scores[pos] = Math.max(scores[pos], dot * invStoredNorm);
            }
        }
    }

    private double readAndNormStored(Object element) {
        InternalArray array = (InternalArray) element;
        checkDimension(array.size());
        double squared = 0;
        for (int d = 0; d < dimension; d++) {
            if (array.isNullAt(d)) {
                throw new IllegalArgumentException("Vector element cannot be null.");
            }
            double value = validateFinite(array.getFloat(d));
            storedBuffer[d] = value;
            squared += value * value;
        }
        return Math.sqrt(squared);
    }

    private void checkDimension(int length) {
        if (length != dimension) {
            throw new IllegalArgumentException(
                    "Query vector dimension mismatch: expected " + length + ", got " + dimension);
        }
    }

    private static float validateFinite(float value) {
        if (!Float.isFinite(value)) {
            throw new IllegalArgumentException("Multivector coordinates must be finite.");
        }
        return value;
    }
}
