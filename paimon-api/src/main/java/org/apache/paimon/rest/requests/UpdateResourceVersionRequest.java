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

import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.annotation.JsonCreator;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.annotation.JsonGetter;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.databind.JsonNode;

/** Request for updating the current file metadata of a resource version. */
@JsonIgnoreProperties(ignoreUnknown = true)
public class UpdateResourceVersionRequest implements RESTRequest {
    private final String uri;
    private final long size;
    private final long lastModifiedTime;

    public UpdateResourceVersionRequest(String uri, long size, long lastModifiedTime) {
        ResourceFileSpec file = new ResourceFileSpec(uri, size, lastModifiedTime);
        this.uri = file.uri();
        this.size = file.size();
        this.lastModifiedTime = file.lastModifiedTime();
    }

    @JsonCreator
    public static UpdateResourceVersionRequest fromJson(
            @JsonProperty("uri") JsonNode uri,
            @JsonProperty("size") JsonNode size,
            @JsonProperty("lastModifiedTime") JsonNode lastModifiedTime) {
        ResourceFileSpec file =
                CreateResourceVersionRequest.parseFileSpec(uri, size, lastModifiedTime);
        return new UpdateResourceVersionRequest(file.uri(), file.size(), file.lastModifiedTime());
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
