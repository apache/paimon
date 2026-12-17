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

package org.apache.paimon.resource;

import org.apache.paimon.annotation.Public;

import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.annotation.JsonCreator;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.annotation.JsonGetter;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.databind.JsonNode;

import java.io.Serializable;
import java.util.Objects;

import static org.apache.paimon.utils.Preconditions.checkArgument;

/**
 * The current file of a resource version. A value of -1 denotes an unknown size or time. URI
 * strings must use standard percent-encoding; plain local file paths are also supported.
 *
 * @since 2.2.0
 */
@Public
public class ResourceFileSpec implements Serializable {
    private static final long serialVersionUID = 1L;
    private final String uri;
    private final long size;
    private final long lastModifiedTime;

    public ResourceFileSpec(String uri, long size, long lastModifiedTime) {
        checkArgument(uri != null && !uri.trim().isEmpty(), "Resource URI must not be empty.");
        checkArgument(size >= -1, "Resource size must be non-negative or -1 (unknown).");
        checkArgument(
                lastModifiedTime >= -1,
                "Resource modification time must be non-negative or -1 (unknown).");
        this.uri = uri;
        this.size = size;
        this.lastModifiedTime = lastModifiedTime;
    }

    @JsonCreator
    private static ResourceFileSpec fromJson(
            @JsonProperty("uri") JsonNode uri,
            @JsonProperty("size") JsonNode size,
            @JsonProperty("lastModifiedTime") JsonNode lastModifiedTime) {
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

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        ResourceFileSpec that = (ResourceFileSpec) o;
        return size == that.size
                && lastModifiedTime == that.lastModifiedTime
                && Objects.equals(uri, that.uri);
    }

    @Override
    public int hashCode() {
        return Objects.hash(uri, size, lastModifiedTime);
    }
}
