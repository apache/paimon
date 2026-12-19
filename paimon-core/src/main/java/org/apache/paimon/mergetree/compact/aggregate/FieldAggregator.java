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

package org.apache.paimon.mergetree.compact.aggregate;

import org.apache.paimon.types.DataType;

import javax.annotation.Nullable;

import java.io.Serializable;

/** abstract class of aggregating a field of a row. */
public abstract class FieldAggregator implements Serializable {

    private static final long serialVersionUID = 1L;

    protected final DataType fieldType;
    protected final String name;

    public FieldAggregator(String name, DataType dataType) {
        this.name = name;
        this.fieldType = dataType;
    }

    public abstract Object agg(Object accumulator, Object inputField);

    public Object aggReversed(Object accumulator, Object inputField) {
        return agg(inputField, accumulator);
    }

    /** reset the aggregator to a clean start state. */
    public void reset() {}

    /**
     * Returns the accumulator before any input is aggregated, or null if the aggregator does not
     * define one. If it is defined, a merge that starts with a retraction starts this field from
     * it, or from null for a nullable field, instead of from the retracted value.
     */
    @Nullable
    public Object emptyAccumulator() {
        return null;
    }

    /**
     * Returns the aggregator for a merge that starts with a retraction. If this aggregator defines
     * an {@link #emptyAccumulator}, such a merge starts from it, or from null for a nullable field,
     * instead of from the retraction, so a partial result can leave the field type even if the
     * merged result fits. The default implementation returns this aggregator.
     *
     * <p>The returned aggregator may keep an accumulator of a wider type. Such an accumulator is
     * only passed to the {@link #agg}, {@link #aggReversed}, {@link #retract}, {@link
     * #mergedResult} and {@link #retractionResult} methods of the same aggregator, which also
     * accept values of the field type. If it is a different instance, it is reset together with
     * this aggregator for each key. {@link #validateRetract} is only called on this aggregator.
     */
    public FieldAggregator retractionFirstAggregator() {
        return this;
    }

    /**
     * Returns the accumulator of a merge that starts with a retraction, before the retraction is
     * aggregated. It is called on the aggregator returned by {@link #retractionFirstAggregator}.
     * {@code accumulator} is the {@link #emptyAccumulator} of the original aggregator, or null for
     * a nullable field, if the original aggregator defines one, and {@code retractField} otherwise.
     * The default implementation returns {@code accumulator}.
     */
    @Nullable
    public Object retractionFirstAccumulator(
            @Nullable Object accumulator, @Nullable Object retractField) {
        return accumulator;
    }

    /**
     * Converts the accumulator of a merge that started with a retraction into the value of the
     * merged result. It is called on the aggregator returned by {@link #retractionFirstAggregator}.
     * More records may be added to the accumulator afterwards, so it must not be modified. The
     * default implementation returns the accumulator.
     */
    @Nullable
    public Object mergedResult(@Nullable Object accumulator) {
        return accumulator;
    }

    /**
     * Converts an accumulator that only received retractions into the value of the emitted retract
     * record. A later merge retracts this value again, so the result must undo the accumulated
     * retractions. It is called on the aggregator returned by {@link #retractionFirstAggregator},
     * and must not modify the accumulator, as {@link #mergedResult} must not.
     */
    @Nullable
    public Object retractionResult(@Nullable Object accumulator) {
        return accumulator;
    }

    public Object retract(Object accumulator, Object retractField) {
        throw retractNotSupported();
    }

    /**
     * Checks that this aggregator supports retracting the given input from the given accumulator,
     * and throws as {@link #retract} does if it does not. The default implementation calls {@link
     * #retract}. Aggregators that support retraction override it to skip the computation, so that a
     * check never fails on, for example, an overflow, but still reject what {@link #retract}
     * rejects for other reasons. Like {@link #retract}, it is called after {@link #reset}.
     */
    public void validateRetract(@Nullable Object accumulator, @Nullable Object retractField) {
        retract(accumulator, retractField);
    }

    private UnsupportedOperationException retractNotSupported() {
        return new UnsupportedOperationException(
                String.format(
                        "Aggregate function '%s' does not support retraction,"
                                + " If you allow this function to ignore retraction messages,"
                                + " you can configure 'fields.${field_name}.ignore-retract'='true'.",
                        name));
    }
}
