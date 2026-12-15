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

package org.apache.paimon.rest.responses;

import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.rest.RESTUtil;

import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.annotation.JsonCreator;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.annotation.JsonGetter;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.databind.JsonNode;

import java.util.ArrayList;
import java.util.List;

import static org.apache.paimon.utils.Preconditions.checkArgument;

/** Response for listing resources globally. */
@JsonIgnoreProperties(ignoreUnknown = true)
public class ListResourcesGloballyResponse implements PagedResponse<Identifier> {

    private static final String FIELD_RESOURCES = "resources";
    private static final String FIELD_NEXT_PAGE_TOKEN = "nextPageToken";

    @JsonProperty(FIELD_RESOURCES)
    private final List<Identifier> resources;

    @JsonProperty(FIELD_NEXT_PAGE_TOKEN)
    private final String nextPageToken;

    public ListResourcesGloballyResponse(List<Identifier> resources, String nextPageToken) {
        if (resources != null) {
            for (Identifier id : resources) {
                checkArgument(
                        id != null
                                && id.getDatabaseName() != null
                                && !id.getDatabaseName().trim().isEmpty()
                                && id.getObjectName() != null
                                && !id.getObjectName().trim().isEmpty(),
                        "Global resource identifier requires non-empty database and object.");
                RESTUtil.validateResourceName(id.getObjectName());
            }
        }
        this.resources = resources;
        this.nextPageToken = nextPageToken;
    }

    @JsonCreator
    public static ListResourcesGloballyResponse fromJson(
            @JsonProperty(FIELD_RESOURCES) JsonNode resources,
            @JsonProperty(FIELD_NEXT_PAGE_TOKEN) String nextPageToken) {
        if (resources == null || resources.isNull()) {
            return new ListResourcesGloballyResponse(null, nextPageToken);
        }
        checkArgument(
                resources.isArray(), "Global resource list field 'resources' must be an array.");
        List<Identifier> identifiers = new ArrayList<>(resources.size());
        for (JsonNode item : resources) {
            checkArgument(
                    item != null && item.isObject(),
                    "Global resource identifier must be a JSON object.");
            JsonNode database = item.get("database");
            JsonNode object = item.get("object");
            checkArgument(
                    database != null
                            && database.isTextual()
                            && object != null
                            && object.isTextual(),
                    "Global resource identifier requires non-empty database and object.");
            identifiers.add(Identifier.create(database.textValue(), object.textValue()));
        }
        return new ListResourcesGloballyResponse(identifiers, nextPageToken);
    }

    @JsonGetter(FIELD_RESOURCES)
    public List<Identifier> resources() {
        return this.resources;
    }

    @JsonGetter(FIELD_NEXT_PAGE_TOKEN)
    public String getNextPageToken() {
        return this.nextPageToken;
    }

    @Override
    public List<Identifier> data() {
        return resources();
    }
}
