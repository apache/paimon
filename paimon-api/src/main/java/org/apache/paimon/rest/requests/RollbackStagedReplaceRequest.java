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

package org.apache.paimon.rest.requests;

import org.apache.paimon.rest.RESTRequest;

import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.annotation.JsonCreator;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.annotation.JsonGetter;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.annotation.JsonInclude;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.annotation.JsonProperty;

import javax.annotation.Nullable;

import java.beans.ConstructorProperties;

/** Request for rolling back an unpublished staged table replacement. */
@JsonIgnoreProperties(ignoreUnknown = true)
public class RollbackStagedReplaceRequest implements RESTRequest {

    private static final String FIELD_EXPECTED_TABLE_UUID = "expectedTableUuid";
    private static final String FIELD_PREVIOUS_SCHEMA_ID = "previousSchemaId";
    private static final String FIELD_PREVIOUS_SNAPSHOT_ID = "previousSnapshotId";
    private static final String FIELD_REPLACED_SCHEMA_ID = "replacedSchemaId";

    @JsonProperty(FIELD_EXPECTED_TABLE_UUID)
    private final String expectedTableUuid;

    @JsonProperty(FIELD_PREVIOUS_SCHEMA_ID)
    private final long previousSchemaId;

    @Nullable
    @JsonInclude(JsonInclude.Include.NON_NULL)
    @JsonProperty(FIELD_PREVIOUS_SNAPSHOT_ID)
    private final Long previousSnapshotId;

    @JsonProperty(FIELD_REPLACED_SCHEMA_ID)
    private final long replacedSchemaId;

    @JsonCreator
    @ConstructorProperties({
        FIELD_EXPECTED_TABLE_UUID,
        FIELD_PREVIOUS_SCHEMA_ID,
        FIELD_PREVIOUS_SNAPSHOT_ID,
        FIELD_REPLACED_SCHEMA_ID
    })
    public RollbackStagedReplaceRequest(
            @JsonProperty(FIELD_EXPECTED_TABLE_UUID) String expectedTableUuid,
            @JsonProperty(FIELD_PREVIOUS_SCHEMA_ID) long previousSchemaId,
            @Nullable @JsonProperty(FIELD_PREVIOUS_SNAPSHOT_ID) Long previousSnapshotId,
            @JsonProperty(FIELD_REPLACED_SCHEMA_ID) long replacedSchemaId) {
        this.expectedTableUuid = expectedTableUuid;
        this.previousSchemaId = previousSchemaId;
        this.previousSnapshotId = previousSnapshotId;
        this.replacedSchemaId = replacedSchemaId;
    }

    @JsonGetter(FIELD_EXPECTED_TABLE_UUID)
    public String getExpectedTableUuid() {
        return expectedTableUuid;
    }

    @JsonGetter(FIELD_PREVIOUS_SCHEMA_ID)
    public long getPreviousSchemaId() {
        return previousSchemaId;
    }

    @Nullable
    @JsonGetter(FIELD_PREVIOUS_SNAPSHOT_ID)
    public Long getPreviousSnapshotId() {
        return previousSnapshotId;
    }

    @JsonGetter(FIELD_REPLACED_SCHEMA_ID)
    public long getReplacedSchemaId() {
        return replacedSchemaId;
    }
}
