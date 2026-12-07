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
     * define one. It is used when a non-nullable field must be initialized from a retraction.
     */
    @Nullable
    public Object emptyAccumulator() {
        return null;
    }

    /**
     * Converts an accumulator that only received retractions into the value of the emitted retract
     * record. A later merge retracts this value again, so the result must undo the accumulated
     * retractions.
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
