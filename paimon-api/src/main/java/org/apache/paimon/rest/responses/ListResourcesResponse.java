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

import org.apache.paimon.rest.RESTUtil;

import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.annotation.JsonCreator;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.annotation.JsonGetter;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.databind.JsonNode;

import java.util.ArrayList;
import java.util.List;

import static org.apache.paimon.utils.Preconditions.checkArgument;

/** Response for listing resources. */
@JsonIgnoreProperties(ignoreUnknown = true)
public class ListResourcesResponse implements PagedResponse<String> {

    private static final String FIELD_RESOURCES = "resources";
    private static final String FIELD_NEXT_PAGE_TOKEN = "nextPageToken";

    @JsonProperty(FIELD_RESOURCES)
    private final List<String> resources;

    @JsonProperty(FIELD_NEXT_PAGE_TOKEN)
    private final String nextPageToken;

    public ListResourcesResponse(List<String> resources, String nextPageToken) {
        if (resources != null) {
            for (String resource : resources) {
                checkArgument(
                        resource != null && !resource.trim().isEmpty(),
                        "Resource list elements must be non-empty strings.");
                RESTUtil.validateResourceName(resource);
            }
        }
        this.resources = resources;
        this.nextPageToken = nextPageToken;
    }

    @JsonCreator
    public static ListResourcesResponse fromJson(
            @JsonProperty(FIELD_RESOURCES) JsonNode resources,
            @JsonProperty(FIELD_NEXT_PAGE_TOKEN) String nextPageToken) {
        if (resources == null || resources.isNull()) {
            return new ListResourcesResponse(null, nextPageToken);
        }
        checkArgument(resources.isArray(), "Resource list field 'resources' must be an array.");
        List<String> names = new ArrayList<>(resources.size());
        for (JsonNode item : resources) {
            checkArgument(
                    item != null && item.isTextual(),
                    "Resource list elements must be non-empty strings.");
            names.add(item.textValue());
        }
        return new ListResourcesResponse(names, nextPageToken);
    }

    @JsonGetter(FIELD_RESOURCES)
    public List<String> resources() {
        return this.resources;
    }

    @JsonGetter(FIELD_NEXT_PAGE_TOKEN)
    public String getNextPageToken() {
        return this.nextPageToken;
    }

    @Override
    public List<String> data() {
        return resources();
    }
}
