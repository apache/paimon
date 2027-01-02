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

package org.apache.paimon.mergetree.compact;

import org.apache.paimon.KeyValue;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.mergetree.compact.aggregate.AggregateMergeFunction;
import org.apache.paimon.mergetree.compact.aggregate.TestLegacyRetractAggFactory;
import org.apache.paimon.options.Options;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowKind;
import org.apache.paimon.types.RowType;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Checks that {@link MergeFunction#validateRetract} accepts the retractions that merging the
 * retraction alone accepts, and rejects the others with the same error, for every merge engine,
 * configuration and retraction shape. Where the merge fails on an overflow, the check may accept.
 *
 * <p>The table has two value groups. They are f1 ordered by f2 and f3 ordered by f4, or, with the
 * sequence fields first, f2 ordered by f1 and f4 ordered by f3. A retraction can set either group,
 * both or none, so a check that ignores which groups a retraction sets fails here.
 */
class ValidateRetractTest {

    private static final RowType TYPE =
            RowType.of(
                    DataTypes.INT().notNull(),
                    DataTypes.INT(),
                    DataTypes.INT(),
                    DataTypes.INT(),
                    DataTypes.INT());

    private static final String[] AGGREGATES = {
        "sum",
        "product",
        "max",
        "min",
        "last_value",
        "last_non_null_value",
        "first_value",
        "first_non_null_value",
        "bool_and",
        "bool_or",
        "listagg",
        "collect",
        "merge_map",
        TestLegacyRetractAggFactory.NAME
    };

    /**
     * Values of f1, f2, f3, f4: each group set or absent, a set group with a null value, a zero
     * that a product can not divide by, and the minimum that a checked sum can not negate.
     */
    private static final Integer[][] RETRACTIONS = {
        {1, 1, 1, 1},
        {1, 1, null, null},
        {null, null, 1, 1},
        {null, null, null, null},
        {null, 1, null, null},
        {null, 1, 1, 1},
        {0, 1, 0, 1},
        {Integer.MIN_VALUE, 1, Integer.MIN_VALUE, 1}
    };

    static Stream<Arguments> configurations() {
        List<Options> partialUpdate = new ArrayList<>();
        List<Options> aggregation = new ArrayList<>();
        for (boolean ignoreDelete : new boolean[] {false, true}) {
            partialUpdate.add(options("ignore-delete", String.valueOf(ignoreDelete)));
        }
        partialUpdate.add(options("partial-update.remove-record-on-delete", "true"));
        for (String first : AGGREGATES) {
            for (String second : new String[] {"sum", "max"}) {
                for (boolean ignoreRetract : new boolean[] {false, true}) {
                    for (boolean sequenceFirst : new boolean[] {false, true}) {
                        // value fields a, b ordered by sequence fields sa, sb
                        String a = sequenceFirst ? "f2" : "f1";
                        String sa = sequenceFirst ? "f1" : "f2";
                        String b = sequenceFirst ? "f4" : "f3";
                        String sb = sequenceFirst ? "f3" : "f4";
                        Options groups = options("fields." + sa + ".sequence-group", a);
                        groups.set("fields." + sb + ".sequence-group", b);
                        groups.set("fields." + a + ".aggregate-function", first);
                        groups.set("fields." + b + ".aggregate-function", second);
                        groups.set(
                                "fields." + a + ".ignore-retract", String.valueOf(ignoreRetract));
                        partialUpdate.add(groups);

                        Options checked = new Options(groups.toMap());
                        checked.set("fields." + a + ".sum.fail-on-overflow", "true");
                        checked.set("fields." + b + ".sum.fail-on-overflow", "true");
                        checked.set("fields." + a + ".product.fail-on-overflow", "true");
                        partialUpdate.add(checked);

                        Options removing = new Options(groups.toMap());
                        removing.set("partial-update.remove-record-on-sequence-group", sa);
                        partialUpdate.add(removing);
                    }

                    Options agg = options("fields.f1.aggregate-function", first);
                    agg.set("fields.f3.aggregate-function", second);
                    agg.set("fields.f1.ignore-retract", String.valueOf(ignoreRetract));
                    aggregation.add(agg);

                    Options aggRemove = new Options(agg.toMap());
                    aggRemove.set("aggregation.remove-record-on-delete", "true");
                    aggregation.add(aggRemove);
                }
            }
        }

        List<Arguments> result = new ArrayList<>();
        for (RowKind kind : new RowKind[] {RowKind.UPDATE_BEFORE, RowKind.DELETE}) {
            for (Integer[] retraction : RETRACTIONS) {
                result.add(Arguments.of("deduplicate", new Options(), kind, retraction));
                for (boolean ignoreDelete : new boolean[] {false, true}) {
                    result.add(
                            Arguments.of(
                                    "first-row",
                                    options("ignore-delete", String.valueOf(ignoreDelete)),
                                    kind,
                                    retraction));
                }
                for (Options options : partialUpdate) {
                    result.add(Arguments.of("partial-update", options, kind, retraction));
                }
                for (Options options : aggregation) {
                    result.add(Arguments.of("aggregation", options, kind, retraction));
                }
            }
        }
        return result.stream();
    }

    @ParameterizedTest(name = "{0} {1} {2}")
    @MethodSource("configurations")
    void testCheckMatchesMerge(String engine, Options options, RowKind kind, Integer[] values) {
        MergeFunction<KeyValue> function;
        try {
            function = factory(engine, options).create();
        } catch (RuntimeException e) {
            // invalid configuration, e.g. an aggregate that does not support the type
            return;
        }
        KeyValue retraction = retraction(kind, values);
        Throwable merge = mergeAlone(function, retraction);
        MergeFunction<KeyValue> checked = factory(engine, options).create();
        if (merge == null) {
            assertThatCode(() -> checked.validateRetract(retraction)).doesNotThrowAnyException();
        } else if (merge instanceof ArithmeticException) {
            // The check does not compute, so it does not fail on an overflow. It does reject a
            // division by zero, which fails for every accumulator. The merge stopped there, so the
            // check may still reject a later field.
            try {
                checked.validateRetract(retraction);
            } catch (ArithmeticException e) {
                assertThat(e).hasMessage(merge.getMessage());
            } catch (UnsupportedOperationException | IllegalArgumentException e) {
                // rejected by a later field, as master rejects it
            }
        } else {
            assertThatThrownBy(() -> checked.validateRetract(retraction))
                    .isInstanceOf(merge.getClass())
                    .hasMessage(merge.getMessage());
        }
        // the check leaves no state behind
        assertThat(mergeAlone(checked, retraction) == null).isEqualTo(merge == null);
    }

    private static KeyValue retraction(RowKind kind, Integer[] values) {
        return new KeyValue()
                .replace(
                        GenericRow.of(1),
                        1,
                        kind,
                        GenericRow.of(1, values[0], values[1], values[2], values[3]));
    }

    /** Merges the retraction alone, as the postpone writer did before the check existed. */
    private static Throwable mergeAlone(MergeFunction<KeyValue> function, KeyValue retraction) {
        try {
            function.reset();
            function.add(retraction);
            function.getResult();
            return null;
        } catch (RuntimeException e) {
            return e;
        }
    }

    private static Options options(String key, String value) {
        Options options = new Options();
        options.set(key, value);
        return options;
    }

    private static MergeFunctionFactory<KeyValue> factory(String engine, Options options) {
        switch (engine) {
            case "deduplicate":
                return DeduplicateMergeFunction.factory(options);
            case "first-row":
                return FirstRowMergeFunction.factory(options);
            case "partial-update":
                return PartialUpdateMergeFunction.factory(
                        options, TYPE, Collections.singletonList("f0"));
            default:
                return AggregateMergeFunction.factory(
                        options, TYPE, Collections.singletonList("f0"));
        }
    }
}
