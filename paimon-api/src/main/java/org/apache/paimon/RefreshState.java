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
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Source progress and aggregate state applied by a materialized table refresh. */
@JsonIgnoreProperties(ignoreUnknown = true)
public final class RefreshState implements Serializable {

    private static final long serialVersionUID = 1L;

    private final Map<String, Long> sourceSnapshots;
    private final Map<String, String> sourceSnapshotUuids;
    private final Map<String, String> sourceSchemaVersions;
    private final List<ScalarAggregateState> scalarAggregates;
    private final List<String> sourceBindings;

    public RefreshState(Map<String, Long> sourceSnapshots) {
        this(sourceSnapshots, null, null);
    }

    public RefreshState(
            Map<String, Long> sourceSnapshots,
            @Nullable Map<String, String> sourceSnapshotUuids,
            @Nullable Map<String, String> sourceSchemaVersions) {
        this(sourceSnapshots, sourceSnapshotUuids, sourceSchemaVersions, null);
    }

    public RefreshState(
            Map<String, Long> sourceSnapshots,
            @Nullable Map<String, String> sourceSnapshotUuids,
            @Nullable Map<String, String> sourceSchemaVersions,
            @Nullable List<ScalarAggregateState> scalarAggregates) {
        this(sourceSnapshots, sourceSnapshotUuids, sourceSchemaVersions, scalarAggregates, null);
    }

    @JsonCreator
    public RefreshState(
            @JsonProperty("sourceSnapshots") Map<String, Long> sourceSnapshots,
            @JsonProperty("sourceSnapshotUuids") @Nullable Map<String, String> sourceSnapshotUuids,
            @JsonProperty("sourceSchemaVersions") @Nullable
                    Map<String, String> sourceSchemaVersions,
            @JsonProperty("scalarAggregates") @Nullable List<ScalarAggregateState> scalarAggregates,
            @JsonProperty("sourceBindings") @Nullable List<String> sourceBindings) {
        this.sourceSnapshots = Collections.unmodifiableMap(new LinkedHashMap<>(sourceSnapshots));
        this.sourceSnapshotUuids = copyOptionalMap(sourceSnapshotUuids);
        this.sourceSchemaVersions = copyOptionalMap(sourceSchemaVersions);
        this.scalarAggregates = copyOptionalList(scalarAggregates);
        this.sourceBindings = copyOptionalList(sourceBindings);
    }

    @JsonGetter("sourceSnapshots")
    public Map<String, Long> sourceSnapshots() {
        return sourceSnapshots;
    }

    @JsonGetter("sourceSnapshotUuids")
    @JsonInclude(JsonInclude.Include.NON_EMPTY)
    public Map<String, String> sourceSnapshotUuids() {
        return sourceSnapshotUuids == null ? Collections.emptyMap() : sourceSnapshotUuids;
    }

    @JsonGetter("sourceSchemaVersions")
    @JsonInclude(JsonInclude.Include.NON_EMPTY)
    public Map<String, String> sourceSchemaVersions() {
        return sourceSchemaVersions == null ? Collections.emptyMap() : sourceSchemaVersions;
    }

    @JsonGetter("scalarAggregates")
    @JsonInclude(JsonInclude.Include.NON_EMPTY)
    public List<ScalarAggregateState> scalarAggregates() {
        return scalarAggregates == null ? Collections.emptyList() : scalarAggregates;
    }

    /** Physical source identities in query input order, including repeated references. */
    @JsonGetter("sourceBindings")
    @JsonInclude(JsonInclude.Include.NON_EMPTY)
    public List<String> sourceBindings() {
        return sourceBindings == null ? Collections.emptyList() : sourceBindings;
    }

    @Override
    public boolean equals(Object other) {
        if (!(other instanceof RefreshState)) {
            return false;
        }
        RefreshState that = (RefreshState) other;
        return sourceSnapshots.equals(that.sourceSnapshots)
                && sourceSnapshotUuids().equals(that.sourceSnapshotUuids())
                && sourceSchemaVersions().equals(that.sourceSchemaVersions())
                && scalarAggregates().equals(that.scalarAggregates())
                && sourceBindings().equals(that.sourceBindings());
    }

    @Override
    public int hashCode() {
        return Objects.hash(
                sourceSnapshots,
                sourceSnapshotUuids(),
                sourceSchemaVersions(),
                scalarAggregates(),
                sourceBindings());
    }

    private static <T> Map<String, T> copyOptionalMap(@Nullable Map<String, T> values) {
        return values == null || values.isEmpty()
                ? Collections.emptyMap()
                : Collections.unmodifiableMap(new LinkedHashMap<>(values));
    }

    private static <T> List<T> copyOptionalList(@Nullable List<T> values) {
        return values == null || values.isEmpty()
                ? Collections.emptyList()
                : Collections.unmodifiableList(new ArrayList<>(values));
    }
}
