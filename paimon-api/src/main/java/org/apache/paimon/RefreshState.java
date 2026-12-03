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
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Source progress published by a materialized table refresh.
 *
 * <p>A snapshot ID alone does not identify a source version: a source that is dropped and recreated
 * with the same name, or rolled back and committed again, reuses snapshot IDs. The commit time of
 * each recorded source snapshot is therefore stored as well, so that a refresh can detect that the
 * recorded snapshot no longer exists in the source. States written before this field existed have
 * no commit times and are not validated.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public final class RefreshState implements Serializable {

    private static final long serialVersionUID = 1L;

    private static final String FIELD_SOURCE_SNAPSHOTS = "sourceSnapshots";
    private static final String FIELD_SOURCE_SNAPSHOT_TIMES = "sourceSnapshotTimes";

    private final Map<String, Long> sourceSnapshots;
    private final Map<String, Long> sourceSnapshotTimes;

    public RefreshState(Map<String, Long> sourceSnapshots) {
        this(sourceSnapshots, null);
    }

    @JsonCreator
    public RefreshState(
            @JsonProperty(FIELD_SOURCE_SNAPSHOTS) Map<String, Long> sourceSnapshots,
            @JsonProperty(FIELD_SOURCE_SNAPSHOT_TIMES) @Nullable
                    Map<String, Long> sourceSnapshotTimes) {
        this.sourceSnapshots = Collections.unmodifiableMap(new LinkedHashMap<>(sourceSnapshots));
        this.sourceSnapshotTimes =
                sourceSnapshotTimes == null
                        ? Collections.emptyMap()
                        : Collections.unmodifiableMap(new LinkedHashMap<>(sourceSnapshotTimes));
    }

    @JsonGetter(FIELD_SOURCE_SNAPSHOTS)
    public Map<String, Long> sourceSnapshots() {
        return sourceSnapshots;
    }

    /**
     * The commit time of each recorded source snapshot, keyed like {@link #sourceSnapshots()}. A
     * source without an entry (an empty source, or a state written by an older version) has no
     * recorded commit time.
     */
    @JsonGetter(FIELD_SOURCE_SNAPSHOT_TIMES)
    @JsonInclude(JsonInclude.Include.NON_EMPTY)
    public Map<String, Long> sourceSnapshotTimes() {
        return sourceSnapshotTimes;
    }

    @Override
    public boolean equals(Object other) {
        if (!(other instanceof RefreshState)) {
            return false;
        }
        RefreshState that = (RefreshState) other;
        return sourceSnapshots.equals(that.sourceSnapshots)
                && sourceSnapshotTimes.equals(that.sourceSnapshotTimes);
    }

    @Override
    public int hashCode() {
        return 31 * sourceSnapshots.hashCode() + sourceSnapshotTimes.hashCode();
    }
}
