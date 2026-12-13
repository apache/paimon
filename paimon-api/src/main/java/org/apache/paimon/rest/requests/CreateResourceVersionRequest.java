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

import org.apache.paimon.resource.ResourceFileSpec;
import org.apache.paimon.rest.RESTRequest;
import org.apache.paimon.rest.RESTUtil;

import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.annotation.JsonCreator;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.annotation.JsonGetter;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.databind.JsonNode;

import javax.annotation.Nullable;

import static org.apache.paimon.utils.Preconditions.checkArgument;

/** Request for registering one version and its uploaded file together. */
@JsonIgnoreProperties(ignoreUnknown = true)
public class CreateResourceVersionRequest implements RESTRequest {
    @Nullable private final String alias;
    private final String uri;
    private final long size;
    private final long lastModifiedTime;

    public CreateResourceVersionRequest(
            @Nullable String alias, String uri, long size, long lastModifiedTime) {
        ResourceFileSpec file = new ResourceFileSpec(uri, size, lastModifiedTime);
        RESTUtil.validateResourceVersionAlias(alias);
        this.alias = alias;
        this.uri = file.uri();
        this.size = file.size();
        this.lastModifiedTime = file.lastModifiedTime();
    }

    @JsonCreator
    public static CreateResourceVersionRequest fromJson(
            @JsonProperty("alias") JsonNode alias,
            @JsonProperty("uri") JsonNode uri,
            @JsonProperty("size") JsonNode size,
            @JsonProperty("lastModifiedTime") JsonNode lastModifiedTime) {
        ResourceFileSpec file = parseFileSpec(uri, size, lastModifiedTime);
        String aliasValue = null;
        if (alias != null && !alias.isNull()) {
            checkArgument(alias.isTextual(), "Resource version alias must be a string or null.");
            aliasValue = alias.textValue();
        }
        return new CreateResourceVersionRequest(
                aliasValue, file.uri(), file.size(), file.lastModifiedTime());
    }

    static ResourceFileSpec parseFileSpec(JsonNode uri, JsonNode size, JsonNode lastModifiedTime) {
        checkArgument(uri != null && uri.isTextual(), "Resource field 'uri' must be a string.");
        checkArgument(
                size != null && size.isIntegralNumber() && size.canConvertToLong(),
                "Resource field 'size' must be a 64-bit integer.");
        checkArgument(
                lastModifiedTime != null
                        && lastModifiedTime.isIntegralNumber()
                        && lastModifiedTime.canConvertToLong(),
                "Resource field 'lastModifiedTime' must be a 64-bit integer.");
        return new ResourceFileSpec(
                uri.textValue(), size.longValue(), lastModifiedTime.longValue());
    }

    @JsonGetter("alias")
    @Nullable
    public String alias() {
        return alias;
    }

    @JsonGetter("uri")
    public String uri() {
        return uri;
    }

    @JsonGetter("size")
    public long size() {
        return size;
    }

    @JsonGetter("lastModifiedTime")
    public long lastModifiedTime() {
        return lastModifiedTime;
    }
}
