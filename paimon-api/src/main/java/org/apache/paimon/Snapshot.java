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

import org.apache.paimon.annotation.Public;
import org.apache.paimon.utils.JsonSerdeUtil;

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
import java.util.UUID;

/**
 * This file is the entrance to all data committed at some specific time point.
 *
 * @since 0.9.0
 */
@Public
@JsonIgnoreProperties(ignoreUnknown = true)
public class Snapshot implements Serializable {

    private static final long serialVersionUID = 1L;

    public static final long FIRST_SNAPSHOT_ID = 1;

    /** Legacy snapshot property for the source position applied to a materialized table. */
    public static final String MATERIALIZED_TABLE_REFRESH_CHECKPOINT =
            "materialized-table.refresh-checkpoint";

    protected static final int CURRENT_VERSION = 3;

    protected static final String FIELD_VERSION = "version";
    protected static final String FIELD_UUID = "uuid";
    protected static final String FIELD_ID = "id";
    protected static final String FIELD_SCHEMA_ID = "schemaId";
    protected static final String FIELD_BASE_MANIFEST_LIST = "baseManifestList";
    protected static final String FIELD_BASE_MANIFEST_LIST_SIZE = "baseManifestListSize";
    protected static final String FIELD_DELTA_MANIFEST_LIST = "deltaManifestList";
    protected static final String FIELD_DELTA_MANIFEST_LIST_SIZE = "deltaManifestListSize";
    protected static final String FIELD_CHANGELOG_MANIFEST_LIST = "changelogManifestList";
    protected static final String FIELD_CHANGELOG_MANIFEST_LIST_SIZE = "changelogManifestListSize";
    protected static final String FIELD_INDEX_MANIFEST = "indexManifest";
    protected static final String FIELD_COMMIT_USER = "commitUser";
    protected static final String FIELD_WRITER_VERSION = "writerVersion";
    protected static final String FIELD_COMMIT_IDENTIFIER = "commitIdentifier";
    protected static final String FIELD_COMMIT_KIND = "commitKind";
    protected static final String FIELD_TIME_MILLIS = "timeMillis";
    protected static final String FIELD_TOTAL_RECORD_COUNT = "totalRecordCount";
    protected static final String FIELD_DELTA_RECORD_COUNT = "deltaRecordCount";
    protected static final String FIELD_CHANGELOG_RECORD_COUNT = "changelogRecordCount";
    protected static final String FIELD_WATERMARK = "watermark";
    protected static final String FIELD_STATISTICS = "statistics";
    protected static final String FIELD_PROPERTIES = "properties";
    protected static final String FIELD_NEXT_ROW_ID = "nextRowId";
    protected static final String FIELD_OPERATION = "operation";
    protected static final String FIELD_REFRESH_STATE = "refreshState";

    // version of snapshot
    @JsonProperty(FIELD_VERSION)
    protected final int version;

    // null for snapshots created before UUID was introduced
    @JsonProperty(FIELD_UUID)
    @JsonInclude(JsonInclude.Include.NON_NULL)
    @Nullable
    protected final String uuid;

    @JsonProperty(FIELD_ID)
    protected final long id;

    @JsonProperty(FIELD_SCHEMA_ID)
    protected final long schemaId;

    // a manifest list recording all changes from the previous snapshots
    @JsonProperty(FIELD_BASE_MANIFEST_LIST)
    protected final String baseManifestList;

    // null for paimon <= 1.0
    @JsonProperty(FIELD_BASE_MANIFEST_LIST_SIZE)
    @JsonInclude(JsonInclude.Include.NON_NULL)
    @Nullable
    protected final Long baseManifestListSize;

    // a manifest list recording all new changes occurred in this snapshot
    // for faster expire and streaming reads
    @JsonProperty(FIELD_DELTA_MANIFEST_LIST)
    protected final String deltaManifestList;

    // null for paimon <= 1.0
    @JsonProperty(FIELD_DELTA_MANIFEST_LIST_SIZE)
    @JsonInclude(JsonInclude.Include.NON_NULL)
    @Nullable
    protected final Long deltaManifestListSize;

    // a manifest list recording all changelog produced in this snapshot
    // null if no changelog is produced
    @JsonProperty(FIELD_CHANGELOG_MANIFEST_LIST)
    @JsonInclude(JsonInclude.Include.NON_NULL)
    @Nullable
    protected final String changelogManifestList;

    // null for paimon <= 1.0 or no changelog
    @JsonProperty(FIELD_CHANGELOG_MANIFEST_LIST_SIZE)
    @JsonInclude(JsonInclude.Include.NON_NULL)
    @Nullable
    protected final Long changelogManifestListSize;

    // a manifest recording all index files of this table
    // null if no index file
    @JsonProperty(FIELD_INDEX_MANIFEST)
    @JsonInclude(JsonInclude.Include.NON_NULL)
    protected final String indexManifest;

    @JsonProperty(FIELD_COMMIT_USER)
    protected final String commitUser;

    // Version of the Paimon writer which created this snapshot.
    // Null for snapshots created before writer version was introduced.
    @JsonProperty(FIELD_WRITER_VERSION)
    @JsonInclude(JsonInclude.Include.NON_NULL)
    @Nullable
    protected final String writerVersion;

    // Mainly for snapshot deduplication.
    //
    // If multiple snapshots have the same commitIdentifier, reading from any of these snapshots
    // must produce the same table.
    //
    // If snapshot A has a smaller commitIdentifier than snapshot B, then snapshot A must be
    // committed before snapshot B, and thus snapshot A must contain older records than snapshot B.
    @JsonProperty(FIELD_COMMIT_IDENTIFIER)
    protected final long commitIdentifier;

    @JsonProperty(FIELD_COMMIT_KIND)
    protected final CommitKind commitKind;

    @JsonProperty(FIELD_TIME_MILLIS)
    protected final long timeMillis;

    // unmerged record count of all live data files in this snapshot
    @JsonProperty(FIELD_TOTAL_RECORD_COUNT)
    protected final long totalRecordCount;

    // net change of the unmerged record count from data files added and deleted in this snapshot
    @JsonProperty(FIELD_DELTA_RECORD_COUNT)
    protected final long deltaRecordCount;

    // record count of all changelog produced in this snapshot
    // null if no changelog
    @JsonProperty(FIELD_CHANGELOG_RECORD_COUNT)
    @JsonInclude(JsonInclude.Include.NON_NULL)
    @Nullable
    protected final Long changelogRecordCount;

    // watermark for input records
    // null if there is no watermark in new committing, and the previous snapshot does not have a
    // watermark
    @JsonProperty(FIELD_WATERMARK)
    @JsonInclude(JsonInclude.Include.NON_NULL)
    @Nullable
    protected final Long watermark;

    // stats file name for statistics of this table
    // null if no stats file
    @JsonInclude(JsonInclude.Include.NON_NULL)
    @JsonProperty(FIELD_STATISTICS)
    @Nullable
    protected final String statistics;

    // properties
    // null for empty properties
    @JsonInclude(JsonInclude.Include.NON_NULL)
    @JsonProperty(FIELD_PROPERTIES)
    @Nullable
    protected final Map<String, String> properties;

    @JsonInclude(JsonInclude.Include.NON_NULL)
    @JsonProperty(FIELD_NEXT_ROW_ID)
    @Nullable
    protected final Long nextRowId;

    @JsonInclude(JsonInclude.Include.NON_NULL)
    @JsonProperty(FIELD_OPERATION)
    @Nullable
    protected final Operation operation;

    @JsonInclude(JsonInclude.Include.NON_NULL)
    @JsonProperty(FIELD_REFRESH_STATE)
    @Nullable
    protected final RefreshState refreshState;

    public Snapshot(
            long id,
            long schemaId,
            String baseManifestList,
            @Nullable Long baseManifestListSize,
            String deltaManifestList,
            @Nullable Long deltaManifestListSize,
            @Nullable String changelogManifestList,
            @Nullable Long changelogManifestListSize,
            @Nullable String indexManifest,
            String commitUser,
            @Nullable String writerVersion,
            long commitIdentifier,
            CommitKind commitKind,
            long timeMillis,
            long totalRecordCount,
            long deltaRecordCount,
            @Nullable Long changelogRecordCount,
            @Nullable Long watermark,
            @Nullable String statistics,
            @Nullable Map<String, String> properties,
            @Nullable Long nextRowId,
            @Nullable Operation operation) {
        this(
                CURRENT_VERSION,
                UUID.randomUUID().toString(),
                id,
                schemaId,
                baseManifestList,
                baseManifestListSize,
                deltaManifestList,
                deltaManifestListSize,
                changelogManifestList,
                changelogManifestListSize,
                indexManifest,
                commitUser,
                writerVersion,
                commitIdentifier,
                commitKind,
                timeMillis,
                totalRecordCount,
                deltaRecordCount,
                changelogRecordCount,
                watermark,
                statistics,
                properties,
                nextRowId,
                operation);
    }

    public Snapshot(
            int version,
            @Nullable String uuid,
            long id,
            long schemaId,
            String baseManifestList,
            @Nullable Long baseManifestListSize,
            String deltaManifestList,
            @Nullable Long deltaManifestListSize,
            @Nullable String changelogManifestList,
            @Nullable Long changelogManifestListSize,
            @Nullable String indexManifest,
            String commitUser,
            @Nullable String writerVersion,
            long commitIdentifier,
            CommitKind commitKind,
            long timeMillis,
            long totalRecordCount,
            long deltaRecordCount,
            @Nullable Long changelogRecordCount,
            @Nullable Long watermark,
            @Nullable String statistics,
            @Nullable Map<String, String> properties,
            @Nullable Long nextRowId,
            @Nullable Operation operation) {
        this(
                version,
                uuid,
                id,
                schemaId,
                baseManifestList,
                baseManifestListSize,
                deltaManifestList,
                deltaManifestListSize,
                changelogManifestList,
                changelogManifestListSize,
                indexManifest,
                commitUser,
                writerVersion,
                commitIdentifier,
                commitKind,
                timeMillis,
                totalRecordCount,
                deltaRecordCount,
                changelogRecordCount,
                watermark,
                statistics,
                properties,
                nextRowId,
                operation,
                null);
    }

    @JsonCreator
    public Snapshot(
            @JsonProperty(FIELD_VERSION) int version,
            @JsonProperty(FIELD_UUID) @Nullable String uuid,
            @JsonProperty(FIELD_ID) long id,
            @JsonProperty(FIELD_SCHEMA_ID) long schemaId,
            @JsonProperty(FIELD_BASE_MANIFEST_LIST) String baseManifestList,
            @JsonProperty(FIELD_BASE_MANIFEST_LIST_SIZE) @Nullable Long baseManifestListSize,
            @JsonProperty(FIELD_DELTA_MANIFEST_LIST) String deltaManifestList,
            @JsonProperty(FIELD_DELTA_MANIFEST_LIST_SIZE) @Nullable Long deltaManifestListSize,
            @JsonProperty(FIELD_CHANGELOG_MANIFEST_LIST) @Nullable String changelogManifestList,
            @JsonProperty(FIELD_CHANGELOG_MANIFEST_LIST_SIZE) @Nullable
                    Long changelogManifestListSize,
            @JsonProperty(FIELD_INDEX_MANIFEST) @Nullable String indexManifest,
            @JsonProperty(FIELD_COMMIT_USER) String commitUser,
            @JsonProperty(FIELD_WRITER_VERSION) @Nullable String writerVersion,
            @JsonProperty(FIELD_COMMIT_IDENTIFIER) long commitIdentifier,
            @JsonProperty(FIELD_COMMIT_KIND) CommitKind commitKind,
            @JsonProperty(FIELD_TIME_MILLIS) long timeMillis,
            @JsonProperty(FIELD_TOTAL_RECORD_COUNT) long totalRecordCount,
            @JsonProperty(FIELD_DELTA_RECORD_COUNT) long deltaRecordCount,
            @JsonProperty(FIELD_CHANGELOG_RECORD_COUNT) @Nullable Long changelogRecordCount,
            @JsonProperty(FIELD_WATERMARK) @Nullable Long watermark,
            @JsonProperty(FIELD_STATISTICS) @Nullable String statistics,
            @JsonProperty(FIELD_PROPERTIES) @Nullable Map<String, String> properties,
            @JsonProperty(FIELD_NEXT_ROW_ID) @Nullable Long nextRowId,
            @JsonProperty(FIELD_OPERATION) @Nullable Operation operation,
            @JsonProperty(FIELD_REFRESH_STATE) @Nullable RefreshState refreshState) {
        this.version = version;
        this.uuid = uuid;
        this.id = id;
        this.schemaId = schemaId;
        this.baseManifestList = baseManifestList;
        this.baseManifestListSize = baseManifestListSize;
        this.deltaManifestList = deltaManifestList;
        this.deltaManifestListSize = deltaManifestListSize;
        this.changelogManifestList = changelogManifestList;
        this.changelogManifestListSize = changelogManifestListSize;
        this.indexManifest = indexManifest;
        this.commitUser = commitUser;
        this.writerVersion = writerVersion;
        this.commitIdentifier = commitIdentifier;
        this.commitKind = commitKind;
        this.timeMillis = timeMillis;
        this.totalRecordCount = totalRecordCount;
        this.deltaRecordCount = deltaRecordCount;
        this.changelogRecordCount = changelogRecordCount;
        this.watermark = watermark;
        this.statistics = statistics;
        this.properties = properties;
        this.nextRowId = nextRowId;
        this.operation = operation;
        this.refreshState = refreshState;
    }

    @JsonGetter(FIELD_VERSION)
    public int version() {
        return version;
    }

    @JsonGetter(FIELD_UUID)
    @Nullable
    public String uuid() {
        return uuid;
    }

    @JsonGetter(FIELD_ID)
    public long id() {
        return id;
    }

    @JsonGetter(FIELD_SCHEMA_ID)
    public long schemaId() {
        return schemaId;
    }

    @JsonGetter(FIELD_BASE_MANIFEST_LIST)
    public String baseManifestList() {
        return baseManifestList;
    }

    @JsonGetter(FIELD_BASE_MANIFEST_LIST_SIZE)
    @Nullable
    public Long baseManifestListSize() {
        return baseManifestListSize;
    }

    @JsonGetter(FIELD_DELTA_MANIFEST_LIST)
    public String deltaManifestList() {
        return deltaManifestList;
    }

    @JsonGetter(FIELD_DELTA_MANIFEST_LIST_SIZE)
    @Nullable
    public Long deltaManifestListSize() {
        return deltaManifestListSize;
    }

    @JsonGetter(FIELD_CHANGELOG_MANIFEST_LIST)
    @Nullable
    public String changelogManifestList() {
        return changelogManifestList;
    }

    @JsonGetter(FIELD_CHANGELOG_MANIFEST_LIST_SIZE)
    @Nullable
    public Long changelogManifestListSize() {
        return changelogManifestListSize;
    }

    @JsonGetter(FIELD_INDEX_MANIFEST)
    @Nullable
    public String indexManifest() {
        return indexManifest;
    }

    @JsonGetter(FIELD_COMMIT_USER)
    public String commitUser() {
        return commitUser;
    }

    @JsonGetter(FIELD_WRITER_VERSION)
    @Nullable
    public String writerVersion() {
        return writerVersion;
    }

    @JsonGetter(FIELD_COMMIT_IDENTIFIER)
    public long commitIdentifier() {
        return commitIdentifier;
    }

    @JsonGetter(FIELD_COMMIT_KIND)
    public CommitKind commitKind() {
        return commitKind;
    }

    @JsonGetter(FIELD_TIME_MILLIS)
    public long timeMillis() {
        return timeMillis;
    }

    @JsonGetter(FIELD_TOTAL_RECORD_COUNT)
    public long totalRecordCount() {
        return totalRecordCount;
    }

    @JsonGetter(FIELD_DELTA_RECORD_COUNT)
    public long deltaRecordCount() {
        return deltaRecordCount;
    }

    @JsonGetter(FIELD_CHANGELOG_RECORD_COUNT)
    @Nullable
    public Long changelogRecordCount() {
        return changelogRecordCount;
    }

    @JsonGetter(FIELD_WATERMARK)
    @Nullable
    public Long watermark() {
        return watermark;
    }

    @JsonGetter(FIELD_STATISTICS)
    @Nullable
    public String statistics() {
        return statistics;
    }

    @JsonGetter(FIELD_PROPERTIES)
    @Nullable
    public Map<String, String> properties() {
        return properties;
    }

    @JsonGetter(FIELD_NEXT_ROW_ID)
    @Nullable
    public Long nextRowId() {
        return nextRowId;
    }

    @JsonGetter(FIELD_OPERATION)
    @Nullable
    public Operation operation() {
        return operation;
    }

    @JsonGetter(FIELD_REFRESH_STATE)
    @Nullable
    public RefreshState refreshState() {
        return refreshState;
    }

    public Snapshot withRefreshState(@Nullable RefreshState state) {
        if (Objects.equals(refreshState, state)) {
            return this;
        }
        return new Snapshot(
                version,
                uuid,
                id,
                schemaId,
                baseManifestList,
                baseManifestListSize,
                deltaManifestList,
                deltaManifestListSize,
                changelogManifestList,
                changelogManifestListSize,
                indexManifest,
                commitUser,
                writerVersion,
                commitIdentifier,
                commitKind,
                timeMillis,
                totalRecordCount,
                deltaRecordCount,
                changelogRecordCount,
                watermark,
                statistics,
                properties,
                nextRowId,
                operation,
                state);
    }

    public String toJson() {
        return JsonSerdeUtil.toJson(this);
    }

    @Override
    public int hashCode() {
        return Objects.hash(
                version,
                uuid,
                id,
                schemaId,
                baseManifestList,
                baseManifestListSize,
                deltaManifestList,
                deltaManifestListSize,
                changelogManifestList,
                changelogManifestListSize,
                indexManifest,
                commitUser,
                writerVersion,
                commitIdentifier,
                commitKind,
                timeMillis,
                totalRecordCount,
                deltaRecordCount,
                changelogRecordCount,
                watermark,
                statistics,
                properties,
                nextRowId,
                operation,
                refreshState);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        Snapshot that = (Snapshot) o;
        return Objects.equals(version, that.version)
                && Objects.equals(uuid, that.uuid)
                && id == that.id
                && schemaId == that.schemaId
                && Objects.equals(baseManifestList, that.baseManifestList)
                && Objects.equals(baseManifestListSize, that.baseManifestListSize)
                && Objects.equals(deltaManifestList, that.deltaManifestList)
                && Objects.equals(deltaManifestListSize, that.deltaManifestListSize)
                && Objects.equals(changelogManifestList, that.changelogManifestList)
                && Objects.equals(changelogManifestListSize, that.changelogManifestListSize)
                && Objects.equals(indexManifest, that.indexManifest)
                && Objects.equals(commitUser, that.commitUser)
                && Objects.equals(writerVersion, that.writerVersion)
                && commitIdentifier == that.commitIdentifier
                && commitKind == that.commitKind
                && timeMillis == that.timeMillis
                && Objects.equals(totalRecordCount, that.totalRecordCount)
                && Objects.equals(deltaRecordCount, that.deltaRecordCount)
                && Objects.equals(changelogRecordCount, that.changelogRecordCount)
                && Objects.equals(watermark, that.watermark)
                && Objects.equals(statistics, that.statistics)
                && Objects.equals(properties, that.properties)
                && Objects.equals(nextRowId, that.nextRowId)
                && operation == that.operation
                && Objects.equals(refreshState, that.refreshState);
    }

    /** Source snapshots and optional aggregate state applied by the materialized table refresh. */
    @JsonIgnoreProperties(ignoreUnknown = true)
    public static final class RefreshState implements Serializable {

        private static final long serialVersionUID = 1L;

        private final Map<String, Long> sourceSnapshots;
        private final List<ScalarAggregateState> scalarAggregates;

        public RefreshState(Map<String, Long> sourceSnapshots) {
            this(sourceSnapshots, null);
        }

        @JsonCreator
        public RefreshState(
                @JsonProperty("sourceSnapshots") Map<String, Long> sourceSnapshots,
                @JsonProperty("scalarAggregates") @Nullable
                        List<ScalarAggregateState> scalarAggregates) {
            this.sourceSnapshots =
                    Collections.unmodifiableMap(new LinkedHashMap<>(sourceSnapshots));
            this.scalarAggregates =
                    scalarAggregates == null
                            ? Collections.emptyList()
                            : Collections.unmodifiableList(new ArrayList<>(scalarAggregates));
        }

        @JsonGetter("sourceSnapshots")
        public Map<String, Long> sourceSnapshots() {
            return sourceSnapshots;
        }

        @JsonGetter("scalarAggregates")
        @JsonInclude(JsonInclude.Include.NON_EMPTY)
        public List<ScalarAggregateState> scalarAggregates() {
            return scalarAggregates;
        }

        @Override
        public boolean equals(Object other) {
            return other instanceof RefreshState
                    && sourceSnapshots.equals(((RefreshState) other).sourceSnapshots)
                    && scalarAggregates.equals(((RefreshState) other).scalarAggregates);
        }

        @Override
        public int hashCode() {
            return Objects.hash(sourceSnapshots, scalarAggregates);
        }
    }

    /** State for one scalar aggregate in the resolved query. */
    @JsonIgnoreProperties(ignoreUnknown = true)
    public static final class ScalarAggregateState implements Serializable {

        private static final long serialVersionUID = 1L;

        private final long count;
        @Nullable private final String sum;
        @Nullable private final String absoluteSum;
        @Nullable private final String extremum;

        public ScalarAggregateState(
                long count, @Nullable String sum, @Nullable String absoluteSum) {
            this(count, sum, absoluteSum, null);
        }

        @JsonCreator
        public ScalarAggregateState(
                @JsonProperty("count") long count,
                @JsonProperty("sum") @Nullable String sum,
                @JsonProperty("absoluteSum") @Nullable String absoluteSum,
                @JsonProperty("extremum") @Nullable String extremum) {
            this.count = count;
            this.sum = sum;
            this.absoluteSum = absoluteSum;
            this.extremum = extremum;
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

        @Nullable
        @JsonGetter("extremum")
        @JsonInclude(JsonInclude.Include.NON_NULL)
        public String extremum() {
            return extremum;
        }

        @Override
        public boolean equals(Object other) {
            if (!(other instanceof ScalarAggregateState)) {
                return false;
            }
            ScalarAggregateState that = (ScalarAggregateState) other;
            return count == that.count
                    && Objects.equals(sum, that.sum)
                    && Objects.equals(absoluteSum, that.absoluteSum)
                    && Objects.equals(extremum, that.extremum);
        }

        @Override
        public int hashCode() {
            return Objects.hash(count, sum, absoluteSum, extremum);
        }
    }

    /** Type of changes in this snapshot. */
    public enum CommitKind {

        /** New data files are appended to the table and no data file is deleted. */
        APPEND,

        /** Changes by compacting existing data files. */
        COMPACT,

        /**
         * New data files are added to overwrite existing data files or just delete existing data
         * files.
         */
        OVERWRITE,

        /** Collect statistics. */
        ANALYZE
    }

    /** Logical operation type that produced this snapshot. */
    public enum Operation {
        WRITE,
        OVERWRITE,
        DELETE,
        TRUNCATE,
        UPDATE,
        MERGE,
        CREATE_TABLE_AS_SELECT,
        REPLACE_TABLE_AS_SELECT,
        CREATE_OR_REPLACE_TABLE_AS_SELECT
    }

    // =================== Utils for reading =========================

    public static Snapshot fromJson(String json) {
        return JsonSerdeUtil.fromJson(json, Snapshot.class);
    }
}
