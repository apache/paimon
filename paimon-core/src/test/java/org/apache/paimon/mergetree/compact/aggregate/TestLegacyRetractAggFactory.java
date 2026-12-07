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

import org.apache.paimon.CoreOptions;
import org.apache.paimon.mergetree.compact.aggregate.factory.FieldAggregatorFactory;
import org.apache.paimon.types.DataType;

import static org.apache.paimon.utils.Preconditions.checkState;

/**
 * Factory of an aggregator that only implements {@code agg}, {@code retract} and {@code reset}, as
 * a third-party aggregator written before {@link FieldAggregator#validateRetract} existed. It
 * initializes its state in {@code reset}, so it fails when it is used before a reset.
 */
public class TestLegacyRetractAggFactory implements FieldAggregatorFactory {

    public static final String NAME = "test_legacy_retract";

    @Override
    public FieldAggregator create(DataType fieldType, CoreOptions options, String field) {
        return new FieldAggregator(NAME, fieldType) {

            private static final long serialVersionUID = 1L;

            private boolean initialized;

            @Override
            public void reset() {
                initialized = true;
            }

            @Override
            public Object agg(Object accumulator, Object inputField) {
                return inputField;
            }

            @Override
            public Object retract(Object accumulator, Object retractField) {
                checkState(initialized, "The aggregator is used before reset().");
                return null;
            }
        };
    }

    @Override
    public String identifier() {
        return NAME;
    }
}
