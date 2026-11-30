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
 * Checks that {@link MergeFunction#validateRetract} accepts exactly the retractions that merging a
 * single retraction accepts, for every merge engine and configuration.
 */
class ValidateRetractTest {

    private static final RowType TYPE =
            RowType.of(DataTypes.INT().notNull(), DataTypes.INT(), DataTypes.INT());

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
        "merge_map"
    };

    static Stream<Arguments> configurations() {
        List<Arguments> result = new ArrayList<>();
        for (RowKind kind : new RowKind[] {RowKind.UPDATE_BEFORE, RowKind.DELETE}) {
            result.add(Arguments.of("deduplicate", new Options(), kind));
            for (boolean ignoreDelete : new boolean[] {false, true}) {
                Options options = new Options();
                options.set("ignore-delete", String.valueOf(ignoreDelete));
                result.add(Arguments.of("first-row", options, kind));
                result.add(Arguments.of("partial-update", options, kind));
            }
            Options removeOnDelete = new Options();
            removeOnDelete.set("partial-update.remove-record-on-delete", "true");
            result.add(Arguments.of("partial-update", removeOnDelete, kind));
            for (String aggregate : AGGREGATES) {
                for (boolean ignoreRetract : new boolean[] {false, true}) {
                    Options group = new Options();
                    group.set("fields.f2.sequence-group", "f1");
                    group.set("fields.f1.aggregate-function", aggregate);
                    group.set("fields.f1.ignore-retract", String.valueOf(ignoreRetract));
                    result.add(Arguments.of("partial-update", group, kind));

                    Options agg = new Options();
                    agg.set("fields.f1.aggregate-function", aggregate);
                    agg.set("fields.f2.aggregate-function", "sum");
                    agg.set("fields.f1.ignore-retract", String.valueOf(ignoreRetract));
                    result.add(Arguments.of("aggregation", agg, kind));

                    Options aggRemove = new Options(agg.toMap());
                    aggRemove.set("aggregation.remove-record-on-delete", "true");
                    result.add(Arguments.of("aggregation", aggRemove, kind));
                }
            }
        }
        return result.stream();
    }

    @ParameterizedTest(name = "{0} {1} {2}")
    @MethodSource("configurations")
    void testCapabilityMatchesMerge(String engine, Options options, RowKind kind) {
        MergeFunction<KeyValue> function;
        try {
            function = factory(engine, options).create();
        } catch (RuntimeException e) {
            // invalid configuration, e.g. an aggregate that does not support the type
            return;
        }
        Throwable merge = mergeOne(function, kind);
        MergeFunction<KeyValue> checked = factory(engine, options).create();
        if (merge == null) {
            assertThatCode(() -> checked.validateRetract(kind)).doesNotThrowAnyException();
        } else {
            assertThatThrownBy(() -> checked.validateRetract(kind))
                    .isInstanceOf(merge.getClass())
                    .hasMessage(merge.getMessage());
        }
        // the check does not leave state behind
        assertThat(mergeOne(checked, kind) == null).isEqualTo(merge == null);
    }

    private static Throwable mergeOne(MergeFunction<KeyValue> function, RowKind kind) {
        try {
            function.reset();
            function.add(
                    new KeyValue().replace(GenericRow.of(1), 1, kind, GenericRow.of(1, null, 1)));
            function.getResult();
            return null;
        } catch (RuntimeException e) {
            return e;
        }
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
