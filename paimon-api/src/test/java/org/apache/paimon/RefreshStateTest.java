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

package org.apache.paimon;

import org.apache.paimon.utils.JsonSerdeUtil;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class RefreshStateTest {

    @Test
    void readsRefreshStateWithoutScalarAggregates() {
        RefreshState state =
                JsonSerdeUtil.fromJson("{\"sourceSnapshots\":{\"source\":2}}", RefreshState.class);

        assertThat(state).isEqualTo(new RefreshState(Collections.singletonMap("source", 2L)));
        assertThat(state.scalarAggregates()).isEmpty();
        assertThat(state.sourceBindings()).isEmpty();
        assertThat(JsonSerdeUtil.toJson(state))
                .doesNotContain("scalarAggregates", "sourceBindings");
    }

    @Test
    void roundTripsExactScalarAggregateState() {
        ScalarAggregateState count = new ScalarAggregateState(7L, null, null);
        ScalarAggregateState sum =
                new ScalarAggregateState(2L, "-9223372036854775809", "9223372036854775811");
        ScalarAggregateState minimum =
                new ScalarAggregateState(1L, null, null, Long.toString(Long.MIN_VALUE));
        List<ScalarAggregateState> aggregates = new ArrayList<>();
        aggregates.add(count);
        aggregates.add(sum);
        aggregates.add(minimum);
        RefreshState state =
                new RefreshState(
                        Collections.singletonMap("source", 2L),
                        Collections.singletonMap("source", "snapshot-uuid"),
                        Collections.singletonMap("source", "schema-version"),
                        aggregates,
                        Collections.singletonList("source"));
        aggregates.clear();

        assertThat(state.scalarAggregates()).containsExactly(count, sum, minimum);
        RefreshState restored =
                JsonSerdeUtil.fromJson(JsonSerdeUtil.toJson(state), RefreshState.class);
        assertThat(restored).isEqualTo(state).hasSameHashCodeAs(state);
        assertThat(restored.sourceBindings()).containsExactly("source");
    }
}
