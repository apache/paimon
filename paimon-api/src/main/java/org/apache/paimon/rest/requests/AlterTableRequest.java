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
import org.apache.paimon.schema.SchemaChange;

import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.annotation.JsonCreator;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.annotation.JsonGetter;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.annotation.JsonInclude;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.annotation.JsonProperty;

import javax.annotation.Nullable;

import java.beans.ConstructorProperties;
import java.util.List;

/** Request for altering table. */
@JsonIgnoreProperties(ignoreUnknown = true)
public class AlterTableRequest implements RESTRequest {

    private static final String FIELD_NEW_UPDATE = "changes";
    private static final String FIELD_EXPECTED_BASE_SCHEMA_ID = "expectedBaseSchemaId";

    @JsonProperty(FIELD_NEW_UPDATE)
    private final List<SchemaChange> changes;

    @Nullable
    @JsonProperty(FIELD_EXPECTED_BASE_SCHEMA_ID)
    @JsonInclude(JsonInclude.Include.NON_NULL)
    private final Long expectedBaseSchemaId;

    public AlterTableRequest(List<SchemaChange> changes) {
        this(changes, null);
    }

    @JsonCreator
    @ConstructorProperties({FIELD_NEW_UPDATE, FIELD_EXPECTED_BASE_SCHEMA_ID})
    public AlterTableRequest(
            @JsonProperty(FIELD_NEW_UPDATE) List<SchemaChange> changes,
            @Nullable @JsonProperty(FIELD_EXPECTED_BASE_SCHEMA_ID) Long expectedBaseSchemaId) {
        this.changes = changes;
        this.expectedBaseSchemaId = expectedBaseSchemaId;
    }

    @JsonGetter(FIELD_NEW_UPDATE)
    public List<SchemaChange> getChanges() {
        return changes;
    }

    @Nullable
    @JsonGetter(FIELD_EXPECTED_BASE_SCHEMA_ID)
    @JsonInclude(JsonInclude.Include.NON_NULL)
    public Long getExpectedBaseSchemaId() {
        return expectedBaseSchemaId;
    }
}
