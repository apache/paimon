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

import static org.apache.paimon.utils.Preconditions.checkArgument;

/** Resource version metadata and its current file. Alias is optional. */
@JsonIgnoreProperties(ignoreUnknown = true)
public class GetResourceVersionResponse extends GetResourceResponse {
    private final int version;
    private final String alias;

    public GetResourceVersionResponse(
            String name,
            String comment,
            String uri,
            long size,
            long lastModifiedTime,
            String resourceType,
            String owner,
            long createdAt,
            String createdBy,
            long updatedAt,
            String updatedBy,
            int version,
            String alias) {
        super(
                name,
                comment,
                uri,
                size,
                lastModifiedTime,
                resourceType,
                owner,
                createdAt,
                createdBy,
                updatedAt,
                updatedBy);
        checkArgument(version >= 0, "Resource version must be a non-negative 32-bit integer.");
        RESTUtil.validateResourceVersionAlias(alias);
        this.version = version;
        this.alias = alias;
    }

    @JsonCreator
    public static GetResourceVersionResponse fromJson(
            @JsonProperty("name") JsonNode name,
            @JsonProperty("comment") String comment,
            @JsonProperty("uri") JsonNode uri,
            @JsonProperty("size") JsonNode size,
            @JsonProperty("lastModifiedTime") JsonNode lastModifiedTime,
            @JsonProperty("resourceType") JsonNode resourceType,
            @JsonProperty("owner") String owner,
            @JsonProperty("createdAt") long createdAt,
            @JsonProperty("createdBy") String createdBy,
            @JsonProperty("updatedAt") long updatedAt,
            @JsonProperty("updatedBy") String updatedBy,
            @JsonProperty("version") JsonNode version,
            @JsonProperty("alias") JsonNode alias) {
        long number = requiredLong(version, "version");
        checkArgument(
                number >= 0 && number <= Integer.MAX_VALUE,
                "Resource version must be a non-negative 32-bit integer.");
        long fileSize = requiredLong(size, "size");
        long modified = requiredLong(lastModifiedTime, "lastModifiedTime");
        return new GetResourceVersionResponse(
                requiredString(name, "name"),
                comment,
                requiredString(uri, "uri"),
                fileSize,
                modified,
                requiredString(resourceType, "resourceType"),
                owner,
                createdAt,
                createdBy,
                updatedAt,
                updatedBy,
                (int) number,
                alias == null || alias.isNull() ? null : requiredString(alias, "alias"));
    }

    @JsonGetter("version")
    public int version() {
        return version;
    }

    @JsonGetter("alias")
    public String alias() {
        return alias;
    }
}
