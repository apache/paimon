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
import org.apache.paimon.data.Decimal;
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.factories.FactoryUtil;
import org.apache.paimon.mergetree.compact.aggregate.factory.FieldAggregatorFactory;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Checks that {@link FieldAggregator#validateRetract} agrees with {@link FieldAggregator#retract}
 * for every aggregate function found through SPI, so an aggregator that supports retraction does
 * not forget to declare it.
 */
class FieldAggregatorValidateRetractTest {

    /** Field types to try, so every aggregate function finds one that it accepts. */
    private static final List<DataType> TYPES =
            Arrays.asList(
                    DataTypes.INT(),
                    DataTypes.BOOLEAN(),
                    DataTypes.STRING(),
                    DataTypes.BYTES(),
                    DataTypes.ARRAY(DataTypes.INT()),
                    DataTypes.ARRAY(
                            DataTypes.ROW(
                                    DataTypes.FIELD(0, "k", DataTypes.INT()),
                                    DataTypes.FIELD(1, "v", DataTypes.INT()))),
                    DataTypes.MAP(DataTypes.INT(), DataTypes.INT()),
                    DataTypes.MAP(
                            DataTypes.INT(),
                            DataTypes.ROW(
                                    DataTypes.FIELD(0, "v", DataTypes.INT()),
                                    DataTypes.FIELD(1, "ts", DataTypes.BIGINT()))));

    /** Some aggregate functions, such as nested_partial_update, need a nested key. */
    private static final CoreOptions OPTIONS =
            CoreOptions.fromMap(Collections.singletonMap("fields.f.nested-key", "k"));

    @Test
    void testValidateRetractMatchesRetract() {
        ClassLoader classLoader = FieldAggregatorFactory.class.getClassLoader();
        List<String> checked = new ArrayList<>();
        for (String identifier :
                FactoryUtil.discoverIdentifiers(classLoader, FieldAggregatorFactory.class)) {
            FieldAggregatorFactory factory =
                    FactoryUtil.discoverFactory(
                            classLoader, FieldAggregatorFactory.class, identifier);
            for (DataType type : TYPES) {
                FieldAggregator aggregator;
                try {
                    aggregator = factory.create(type, OPTIONS, "f");
                } catch (RuntimeException e) {
                    // the aggregate function does not accept this type
                    continue;
                }
                // merge functions reset their aggregators before using them
                aggregator.reset();
                UnsupportedOperationException unsupported = retractUnsupported(aggregator);
                if (unsupported == null) {
                    assertThatCode(() -> aggregator.validateRetract(null, null))
                            .as(factory.identifier())
                            .doesNotThrowAnyException();
                } else {
                    assertThatThrownBy(() -> aggregator.validateRetract(null, null))
                            .as(factory.identifier())
                            .isInstanceOf(UnsupportedOperationException.class)
                            .hasMessage(unsupported.getMessage());
                }
                // the ignore-retract wrapper always supports retraction
                assertThatCode(
                                () ->
                                        new FieldIgnoreRetractAgg(aggregator)
                                                .validateRetract(null, null))
                        .doesNotThrowAnyException();
                checked.add(factory.identifier());
                break;
            }
        }
        assertThat(checked)
                .contains(
                        "sum",
                        "product",
                        "collect",
                        "merge_map",
                        "nested_update",
                        "last_value",
                        "last_non_null_value",
                        "primary-key",
                        "max",
                        "first_value",
                        "nested_partial_update",
                        TestLegacyRetractAggFactory.NAME)
                .doesNotHaveDuplicates();
    }

    @Test
    void testBuiltInChecksDoNotCompute() {
        // a checked sum would overflow when retracting MIN from an empty accumulator
        FieldAggregator sum =
                FieldAggregatorFactory.create(
                        DataTypes.BIGINT(),
                        "f",
                        "sum",
                        CoreOptions.fromMap(
                                Collections.singletonMap("fields.f.sum.fail-on-overflow", "true")));
        assertThatThrownBy(() -> sum.retract(null, Long.MIN_VALUE))
                .isInstanceOf(ArithmeticException.class);
        assertThatCode(() -> sum.validateRetract(null, Long.MIN_VALUE)).doesNotThrowAnyException();
    }

    @Test
    void testProductRejectsRetractionOfZero() {
        // dividing by zero fails whatever the accumulator is, unlike an overflow
        FieldAggregator product =
                FieldAggregatorFactory.create(
                        DataTypes.INT(),
                        "f",
                        "product",
                        CoreOptions.fromMap(
                                Collections.singletonMap(
                                        "fields.f.product.fail-on-overflow", "true")));
        assertThatThrownBy(() -> product.validateRetract(5, 0))
                .isInstanceOf(ArithmeticException.class)
                .hasMessage("/ by zero");
        assertThatCode(() -> product.validateRetract(null, 0)).doesNotThrowAnyException();
        assertThatCode(() -> product.validateRetract(Integer.MIN_VALUE, -1))
                .doesNotThrowAnyException();

        FieldAggregator decimal =
                FieldAggregatorFactory.create(DataTypes.DECIMAL(2, 0), "f", "product", OPTIONS);
        Decimal zero = Decimal.fromBigDecimal(BigDecimal.ZERO, 2, 0);
        Decimal five = Decimal.fromBigDecimal(BigDecimal.valueOf(5), 2, 0);
        assertThatThrownBy(() -> decimal.validateRetract(five, zero))
                .isInstanceOf(ArithmeticException.class);
        assertThatCode(() -> decimal.validateRetract(five, five)).doesNotThrowAnyException();
    }

    @Test
    void testLegacyAggregatorKeepsItsRetraction() {
        // an aggregator written against the API before validateRetract existed
        FieldAggregator legacy =
                FieldAggregatorFactory.create(
                        DataTypes.INT(), "f", TestLegacyRetractAggFactory.NAME, OPTIONS);
        legacy.reset();
        assertThatCode(() -> legacy.validateRetract(1, 1)).doesNotThrowAnyException();
    }

    @Test
    void testNestedUpdateChecksNullNestedKeys() {
        Map<String, String> options = new HashMap<>();
        options.put("fields.f.nested-key", "k");
        options.put("fields.f.nested-key-null-strategy", "error");
        FieldAggregator nested =
                FieldAggregatorFactory.create(
                        DataTypes.ARRAY(
                                DataTypes.ROW(
                                        DataTypes.FIELD(0, "k", DataTypes.INT()),
                                        DataTypes.FIELD(1, "v", DataTypes.INT()))),
                        "f",
                        "nested_update",
                        CoreOptions.fromMap(options));
        GenericArray valid = new GenericArray(new Object[] {GenericRow.of(1, 1)});
        GenericArray nullKey = new GenericArray(new Object[] {GenericRow.of(null, 1)});
        String message = "Nested key contains null values. Primary key fields must not be null.";

        // the check rejects a null nested key in the accumulator or the retraction, as retract
        assertThatCode(() -> nested.validateRetract(valid, valid)).doesNotThrowAnyException();
        for (Object[] inputs : new Object[][] {{valid, nullKey}, {nullKey, valid}}) {
            assertThatThrownBy(() -> nested.retract(inputs[0], inputs[1]))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage(message);
            assertThatThrownBy(() -> nested.validateRetract(inputs[0], inputs[1]))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage(message);
        }
        // retract returns early without an accumulator or a retraction
        assertThatCode(() -> nested.validateRetract(null, nullKey)).doesNotThrowAnyException();
        assertThatCode(() -> nested.validateRetract(nullKey, null)).doesNotThrowAnyException();
    }

    private static UnsupportedOperationException retractUnsupported(FieldAggregator aggregator) {
        try {
            // null input is handled by every aggregator that supports retraction
            aggregator.retract(null, null);
            return null;
        } catch (UnsupportedOperationException e) {
            return e;
        }
    }
}
