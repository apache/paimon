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

import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.annotation.JsonCreator;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.annotation.JsonGetter;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.annotation.JsonInclude;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.annotation.JsonProperty;

import javax.annotation.Nullable;

import java.io.Serializable;
import java.util.Objects;

/** Count and exact unscaled sums for an additive scalar aggregate. */
@JsonIgnoreProperties(ignoreUnknown = true)
public final class ScalarAggregateState implements Serializable {

    private static final long serialVersionUID = 1L;

    private final long count;
    @Nullable private final String sum;
    @Nullable private final String absoluteSum;

    @JsonCreator
    public ScalarAggregateState(
            @JsonProperty("count") long count,
            @JsonProperty("sum") @Nullable String sum,
            @JsonProperty("absoluteSum") @Nullable String absoluteSum) {
        this.count = count;
        this.sum = sum;
        this.absoluteSum = absoluteSum;
    }

    @JsonGetter("count")
    public long count() {
        return count;
    }

    @Nullable
    @JsonGetter("sum")
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public String sum() {
        return sum;
    }

    @Nullable
    @JsonGetter("absoluteSum")
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public String absoluteSum() {
        return absoluteSum;
    }

    @Override
    public boolean equals(Object other) {
        if (!(other instanceof ScalarAggregateState)) {
            return false;
        }
        ScalarAggregateState that = (ScalarAggregateState) other;
        return count == that.count
                && Objects.equals(sum, that.sum)
                && Objects.equals(absoluteSum, that.absoluteSum);
    }

    @Override
    public int hashCode() {
        return Objects.hash(count, sum, absoluteSum);
    }
}
