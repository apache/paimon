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

package org.apache.paimon.predicate;

import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.InstantiationUtil;
import org.apache.paimon.utils.JsonSerdeUtil;

import org.junit.jupiter.api.Test;

import java.util.Arrays;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ArrayFieldContainsTest {
    private final RowType element =
            new RowType(
                    Arrays.asList(
                            new DataField(10, "id", DataTypes.INT()),
                            new DataField(11, "value", DataTypes.STRING())));
    private final PredicateBuilder builder =
            new PredicateBuilder(RowType.of(DataTypes.ARRAY(element)));

    @Test
    void matchesOnlySelectedFieldAndRoundTrips() throws Exception {
        Predicate predicate = builder.arrayFieldContains(0, "value", BinaryString.fromString("厨房"));
        GenericRow row =
                GenericRow.of(
                        new GenericArray(
                                new Object[] {
                                    null,
                                    GenericRow.of(123, null),
                                    GenericRow.of(456, BinaryString.fromString("厨房"))
                                }));
        assertThat(predicate.test(row)).isTrue();
        assertThat(builder.arrayFieldContains(0, "id", 456).test(row)).isTrue();
        assertThat(builder.arrayFieldContains(0, "id", 789).test(row)).isFalse();
        assertThat(predicate.test(GenericRow.of((Object) null))).isFalse();
        assertThat(predicate.test(GenericRow.of(new GenericArray(new Object[0])))).isFalse();
        assertThat(builder.arrayFieldContains(0, "id", null).test(row)).isFalse();
        assertThat(InstantiationUtil.clone(predicate)).isEqualTo(predicate);
        Predicate restored =
                JsonSerdeUtil.fromJson(JsonSerdeUtil.toJson(predicate), Predicate.class);
        assertThat(restored).isEqualTo(predicate);
        assertThat(restored.test(row)).isTrue();
    }

    @Test
    void rejectsInvalidField() {
        assertThatThrownBy(() -> builder.arrayFieldContains(0, "missing", 1))
                .isInstanceOf(RuntimeException.class);
        assertThatThrownBy(
                        () ->
                                new PredicateBuilder(RowType.of(DataTypes.ARRAY(DataTypes.INT())))
                                        .arrayFieldContains(0, "id", 1))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(new ArrayFieldContains(10)).isNotEqualTo(new ArrayFieldContains(11));
    }
}
