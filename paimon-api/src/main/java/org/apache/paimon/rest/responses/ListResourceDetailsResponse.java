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

import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.annotation.JsonCreator;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.annotation.JsonGetter;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.annotation.JsonProperty;

import java.util.List;

import static org.apache.paimon.utils.Preconditions.checkArgument;

/** Response for listing resource details. */
@JsonIgnoreProperties(ignoreUnknown = true)
public class ListResourceDetailsResponse implements PagedResponse<GetResourceResponse> {

    private static final String FIELD_RESOURCES = "resources";
    private static final String FIELD_NEXT_PAGE_TOKEN = "nextPageToken";

    @JsonProperty(FIELD_RESOURCES)
    private final List<GetResourceResponse> resources;

    @JsonProperty(FIELD_NEXT_PAGE_TOKEN)
    private final String nextPageToken;

    public ListResourceDetailsResponse(
            @JsonProperty(FIELD_RESOURCES) List<GetResourceResponse> resources) {
        this(resources, null);
    }

    @JsonCreator
    public ListResourceDetailsResponse(
            @JsonProperty(FIELD_RESOURCES) List<GetResourceResponse> resources,
            @JsonProperty(FIELD_NEXT_PAGE_TOKEN) String nextPageToken) {
        if (resources != null) {
            for (GetResourceResponse resource : resources) {
                checkArgument(
                        resource != null, "Resource details list must not contain null elements.");
            }
        }
        this.resources = resources;
        this.nextPageToken = nextPageToken;
    }

    @JsonGetter(FIELD_RESOURCES)
    public List<GetResourceResponse> getResources() {
        return this.resources;
    }

    @JsonGetter(FIELD_NEXT_PAGE_TOKEN)
    public String getNextPageToken() {
        return this.nextPageToken;
    }

    @Override
    public List<GetResourceResponse> data() {
        return getResources();
    }
}
