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
import org.apache.paimon.schema.Schema;

import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.annotation.JsonCreator;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.annotation.JsonGetter;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.annotation.JsonInclude;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.annotation.JsonProperty;

import javax.annotation.Nullable;

import java.beans.ConstructorProperties;

/** Request for replacing table. */
@JsonIgnoreProperties(ignoreUnknown = true)
public class ReplaceTableRequest implements RESTRequest {

    private static final String FIELD_SCHEMA = "schema";
    private static final String FIELD_EXPECTED_TABLE_UUID = "expectedTableUuid";
    private static final String FIELD_EXPECTED_SCHEMA_ID = "expectedSchemaId";
    private static final String FIELD_EXPECTED_SNAPSHOT_ID = "expectedSnapshotId";
    private static final String FIELD_CHECK_EXPECTED_SNAPSHOT = "checkExpectedSnapshot";

    @JsonProperty(FIELD_SCHEMA)
    private final Schema schema;

    @Nullable
    @JsonInclude(JsonInclude.Include.NON_NULL)
    @JsonProperty(FIELD_EXPECTED_TABLE_UUID)
    private final String expectedTableUuid;

    @Nullable
    @JsonInclude(JsonInclude.Include.NON_NULL)
    @JsonProperty(FIELD_EXPECTED_SCHEMA_ID)
    private final Long expectedSchemaId;

    @Nullable
    @JsonInclude(JsonInclude.Include.NON_NULL)
    @JsonProperty(FIELD_EXPECTED_SNAPSHOT_ID)
    private final Long expectedSnapshotId;

    @Nullable
    @JsonInclude(JsonInclude.Include.NON_NULL)
    @JsonProperty(FIELD_CHECK_EXPECTED_SNAPSHOT)
    private final Boolean checkExpectedSnapshot;

    public ReplaceTableRequest(Schema schema) {
        this(schema, null, null, null, null);
    }

    @JsonCreator
    @ConstructorProperties({
        FIELD_SCHEMA,
        FIELD_EXPECTED_TABLE_UUID,
        FIELD_EXPECTED_SCHEMA_ID,
        FIELD_EXPECTED_SNAPSHOT_ID,
        FIELD_CHECK_EXPECTED_SNAPSHOT
    })
    public ReplaceTableRequest(
            @JsonProperty(FIELD_SCHEMA) Schema schema,
            @Nullable @JsonProperty(FIELD_EXPECTED_TABLE_UUID) String expectedTableUuid,
            @Nullable @JsonProperty(FIELD_EXPECTED_SCHEMA_ID) Long expectedSchemaId,
            @Nullable @JsonProperty(FIELD_EXPECTED_SNAPSHOT_ID) Long expectedSnapshotId,
            @Nullable @JsonProperty(FIELD_CHECK_EXPECTED_SNAPSHOT) Boolean checkExpectedSnapshot) {
        this.schema = schema;
        this.expectedTableUuid = expectedTableUuid;
        this.expectedSchemaId = expectedSchemaId;
        this.expectedSnapshotId = expectedSnapshotId;
        this.checkExpectedSnapshot = checkExpectedSnapshot;
    }

    @JsonGetter(FIELD_SCHEMA)
    public Schema getSchema() {
        return schema;
    }

    @Nullable
    @JsonGetter(FIELD_EXPECTED_TABLE_UUID)
    public String getExpectedTableUuid() {
        return expectedTableUuid;
    }

    @Nullable
    @JsonGetter(FIELD_EXPECTED_SCHEMA_ID)
    public Long getExpectedSchemaId() {
        return expectedSchemaId;
    }

    @Nullable
    @JsonGetter(FIELD_EXPECTED_SNAPSHOT_ID)
    public Long getExpectedSnapshotId() {
        return expectedSnapshotId;
    }

    @Nullable
    @JsonGetter(FIELD_CHECK_EXPECTED_SNAPSHOT)
    public Boolean getCheckExpectedSnapshot() {
        return checkExpectedSnapshot;
    }

    @Override
    public boolean isRetrySafe() {
        return expectedTableUuid == null
                && expectedSchemaId == null
                && !Boolean.TRUE.equals(checkExpectedSnapshot);
    }
}
