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

import org.apache.paimon.casting.CastElementGetter;
import org.apache.paimon.casting.CastedVector;
import org.apache.paimon.data.BinaryVector;
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.InternalArray;
import org.apache.paimon.predicate.VectorDistanceRange;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.FloatType;
import org.apache.paimon.types.VectorType;
import org.apache.paimon.utils.IntArrayList;

import org.junit.jupiter.api.Test;

import java.io.IOException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link VectorSearchMetric}. */
class VectorSearchMetricTest {

    @Test
    void testMaxSimResetsNegativeScoresAndValidatesEmbeddingLists() {
        ArrayType column = new ArrayType(new ArrayType(new FloatType()));
        MaxSimScorer scorer = new MaxSimScorer(column, new float[][] {{Float.MAX_VALUE}, {1}});
        GenericArray negative = new GenericArray(new float[] {-Float.MAX_VALUE});
        GenericArray positive = new GenericArray(new float[] {Float.MIN_VALUE});
        assertThat(scorer.score(new GenericArray(new Object[] {positive, positive}))).isEqualTo(2f);
        assertThat(scorer.score(new GenericArray(new Object[] {null, negative}))).isEqualTo(-2f);
        assertThat(scorer.score(new GenericArray(new Object[0])))
                .isEqualTo(Float.NEGATIVE_INFINITY);
        assertThatIllegalArgumentException()
                .isThrownBy(() -> new MaxSimScorer(column, new float[0][]));
        assertThatIllegalArgumentException()
                .isThrownBy(() -> new MaxSimScorer(column, new float[][] {{1}, {1, 2}}));
        assertThatIllegalArgumentException()
                .isThrownBy(
                        () ->
                                scorer.score(
                                        new GenericArray(
                                                new Object[] {
                                                    new GenericArray(new float[] {Float.NaN})
                                                })));
    }

    @Test
    void testMaxSimKeepsQueryCoordinatesAndNormTogether() {
        float[][] queries = {{1f, 0f}};
        MaxSimScorer scorer =
                new MaxSimScorer(new ArrayType(new ArrayType(new FloatType())), queries);
        queries[0][0] = 3f;
        GenericArray row = new GenericArray(new Object[] {new GenericArray(new float[] {1f, 0f})});
        assertThat(scorer.score(row)).isEqualTo(1f);
    }

    @Test
    void testMaxSimHandlesZeroVectorsAndNullCoordinates() {
        ArrayType column = new ArrayType(new ArrayType(new FloatType()));
        MaxSimScorer zeroQueryScorer = new MaxSimScorer(column, new float[][] {{0f, 0f}, {3f, 4f}});
        GenericArray stored =
                new GenericArray(
                        new Object[] {
                            new GenericArray(new float[] {0f, 0f}),
                            new GenericArray(new float[] {6f, 8f})
                        });
        assertThat(zeroQueryScorer.score(stored)).isEqualTo(1f);

        assertThatIllegalArgumentException()
                .isThrownBy(
                        () ->
                                zeroQueryScorer.score(
                                        new GenericArray(
                                                new Object[] {
                                                    new GenericArray(new Object[] {1f, null})
                                                })));
    }

    @Test
    void testMaxSimAllElementPathsSelectionAndValidation() {
        float[][] queries = {{1f, 0f}, {0f, 1f}, {3f, 4f}};

        // InternalVector path via ARRAY<VECTOR(2)>
        ArrayType vectorArrayCol = new ArrayType(new VectorType(2, new FloatType()));
        MaxSimScorer vectorScorer = new MaxSimScorer(vectorArrayCol, queries);
        GenericArray vectorRow =
                new GenericArray(
                        new Object[] {
                            BinaryVector.fromPrimitiveArray(new float[] {0f, 0f}),
                            BinaryVector.fromPrimitiveArray(new float[] {0f, 5f}),
                            BinaryVector.fromPrimitiveArray(new float[] {6f, 8f})
                        });
        IntArrayList selected = new IntArrayList(2);
        selected.add(2);
        selected.add(0);
        double[] selectedScores = new double[2];
        vectorScorer.bestMatches(vectorRow, selected, selectedScores);
        assertThat(selectedScores[0]).isCloseTo(1.0, org.assertj.core.data.Offset.offset(1e-6));
        assertThat(selectedScores[1]).isCloseTo(0.6, org.assertj.core.data.Offset.offset(1e-6));

        // InternalArray path
        ArrayType arrayCol = new ArrayType(new ArrayType(new FloatType()));
        MaxSimScorer arrayScorer = new MaxSimScorer(arrayCol, queries);
        GenericArray genericArrayRow =
                new GenericArray(
                        new Object[] {
                            new GenericArray(new float[] {0f, 5f}),
                            new GenericArray(new float[] {6f, 8f})
                        });
        double[] fullScores = new double[3];
        arrayScorer.bestMatches(genericArrayRow, null, fullScores);
        assertThat(fullScores[2]).isCloseTo(1.0, org.assertj.core.data.Offset.offset(1e-6));
        assertThat(fullScores[0]).isCloseTo(0.6, org.assertj.core.data.Offset.offset(1e-6));
        assertThat(fullScores[1]).isCloseTo(1.0, org.assertj.core.data.Offset.offset(1e-6));
        assertThat(arrayScorer.score(genericArrayRow))
                .isCloseTo(2.6f, org.assertj.core.data.Offset.offset(1e-6f));

        // Nullable InternalVector wrappers must still reject null coordinates even when the
        // underlying float slot is zeroed.
        CastedVector nullableVector =
                new CastedVector(
                        new CastElementGetter(
                                InternalArray.createElementGetter(new FloatType()), v -> v)) {
                    @Override
                    public boolean isNullAt(int pos) {
                        return pos == 1;
                    }
                };
        nullableVector.replaceVector(BinaryVector.fromPrimitiveArray(new float[] {1f, 0f}));
        assertThatIllegalArgumentException()
                .isThrownBy(
                        () -> vectorScorer.score(new GenericArray(new Object[] {nullableVector})))
                .withMessage("Vector element cannot be null.");

        // Stored non-finite and mismatched-dimension vectors fail validation.
        assertThatIllegalArgumentException()
                .isThrownBy(
                        () ->
                                vectorScorer.score(
                                        new GenericArray(
                                                new Object[] {
                                                    BinaryVector.fromPrimitiveArray(
                                                            new float[] {
                                                                1f, Float.POSITIVE_INFINITY
                                                            })
                                                })));
        assertThatIllegalArgumentException()
                .isThrownBy(
                        () ->
                                arrayScorer.score(
                                        new GenericArray(
                                                new Object[] {
                                                    new GenericArray(new float[] {1f, 2f, 3f})
                                                })))
                .withMessage("Query vector dimension mismatch: expected 2, got 3");
    }

    @Test
    void testNormalizeAndSupportedMetrics() {
        assertThat(VectorSearchMetric.normalize("INNER-PRODUCT")).isEqualTo("inner_product");
        assertThat(VectorSearchMetric.isSupported("L2")).isTrue();
        assertThat(VectorSearchMetric.isSupported("Cosine")).isTrue();
        assertThat(VectorSearchMetric.isSupported("INNER-PRODUCT")).isTrue();
        assertThat(VectorSearchMetric.isSupported("manhattan")).isFalse();
        assertThat(VectorSearchMetric.isSupported(null)).isFalse();
    }

    @Test
    void testScoreAndDistanceForSupportedMetrics() {
        float[] query = {2, 0};
        float[] stored = {1, 0};

        assertThat(VectorSearchMetric.computeScore(query, stored, "l2")).isEqualTo(0.5F);
        assertThat(VectorSearchMetric.computeDistance(query, stored, "l2")).isEqualTo(1F);
        assertThat(VectorSearchMetric.computeScore(query, stored, "cosine")).isEqualTo(1F);
        assertThat(VectorSearchMetric.computeDistance(query, stored, "cosine")).isEqualTo(0F);
        assertThat(VectorSearchMetric.computeScore(query, stored, "inner_product")).isEqualTo(2F);
        assertThat(VectorSearchMetric.computeDistance(query, stored, "inner_product"))
                .isEqualTo(-2F);
    }

    @Test
    void testZeroVectorCosine() {
        float[] zero = {0, 0};
        float[] stored = {1, 2};

        assertThat(VectorSearchMetric.computeScore(zero, stored, "cosine")).isZero();
        assertThat(VectorSearchMetric.computeDistance(zero, stored, "cosine")).isEqualTo(1F);
    }

    @Test
    void testCosineScoreIsUnclampedButDistanceIsBounded() {
        float[] query = {0.34558418F, 0.82161814F};
        float[] stored = {0.3455843F, 0.82161707F};

        assertThat(VectorSearchMetric.computeScore(query, stored, "cosine")).isEqualTo(1.0000001F);
        assertThat(VectorSearchMetric.computeDistance(query, stored, "cosine")).isZero();
    }

    @Test
    void testRepresentativeAndLargeL2UseFloatAccumulation() {
        assertThat(
                        VectorSearchMetric.computeDistance(
                                new float[] {0.1F, 0.2F, 0.3F},
                                new float[] {0.4F, 0.5F, 0.6F},
                                "l2"))
                .isEqualTo(0.27F);

        float[] query = {100_000F, 100_000F, 1F};
        float[] stored = {-100_000F, -100_000F, 0F};
        float distance = VectorSearchMetric.computeDistance(query, stored, "l2");
        assertThat(distance).isEqualTo(80_000_000_000F);
        assertThat(VectorSearchMetric.computeScore(query, stored, "l2"))
                .isEqualTo(1F / (1F + distance));
    }

    @Test
    void testScoreToDistance() {
        assertThat(VectorSearchMetric.scoreToDistance(0.25F, "l2")).isEqualTo(3F);
        assertThat(VectorSearchMetric.scoreToDistance(0.25F, "cosine")).isEqualTo(0.75F);
        assertThat(VectorSearchMetric.scoreToDistance(1.0000001F, "cosine")).isZero();
        assertThat(VectorSearchMetric.scoreToDistance(-1.0000001F, "cosine")).isEqualTo(2F);
        assertThat(VectorSearchMetric.scoreToDistance(0.25F, "inner_product")).isEqualTo(-0.25F);
        assertThatIllegalArgumentException()
                .isThrownBy(() -> VectorSearchMetric.scoreToDistance(1F, "manhattan"))
                .withMessageContaining("Unknown vector search metric");
    }

    @Test
    void testEvaluateRangeScoreAndOverflowPolicy() throws IOException {
        float[] query = {2, 0};
        float[] stored = {1, 0};
        assertThat(
                        VectorSearchMetric.evaluateRangeScore(
                                query, stored, "l2", VectorDistanceRange.atMost(1.0), 7L))
                .isEqualTo(0.5F);
        assertThat(
                        VectorSearchMetric.evaluateRangeScore(
                                query, stored, "l2", VectorDistanceRange.atMost(0.5), 7L))
                .isNaN();

        float[] extreme = {1e20F, 0};
        float[] opposite = {-1e20F, 0};
        assertThat(
                        VectorSearchMetric.evaluateRangeScore(
                                extreme, opposite, "l2", VectorDistanceRange.atMost(10.0), 9L))
                .isNaN();
        assertThatThrownBy(
                        () ->
                                VectorSearchMetric.evaluateRangeScore(
                                        extreme,
                                        opposite,
                                        "l2",
                                        VectorDistanceRange.atLeast(0.0),
                                        9L))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("Non-finite vector distance")
                .hasMessageContaining("row 9");
        assertThatThrownBy(
                        () ->
                                VectorSearchMetric.evaluateRangeScore(
                                        extreme,
                                        extreme,
                                        "inner_product",
                                        VectorDistanceRange.atMost(10.0),
                                        11L))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("Non-finite vector distance")
                .hasMessageContaining("row 11");
    }
}
