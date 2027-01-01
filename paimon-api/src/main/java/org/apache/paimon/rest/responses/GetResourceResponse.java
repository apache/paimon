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
import org.apache.paimon.resource.Resource;
import org.apache.paimon.resource.ResourceType;
import org.apache.paimon.rest.RESTResponse;

import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.annotation.JsonCreator;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.annotation.JsonValue;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.databind.JsonNode;

import javax.annotation.Nullable;

import java.nio.charset.StandardCharsets;

import static org.apache.paimon.rest.ResourcePaths.checkResourcePathSegment;
import static org.apache.paimon.utils.Preconditions.checkArgument;

/** Logical metadata returned by resource creation and lookup, even before the first version. */
public class GetResourceResponse implements RESTResponse {

    private final Resource resource;

    public GetResourceResponse(Resource resource) {
        checkResource(resource);
        this.resource = resource;
    }

    static void checkResource(Resource resource) {
        checkArgument(resource != null, "Resource must not be null.");
        checkResourcePathSegment(resource.identifier().getDatabaseName());
        checkResourcePathSegment(resource.identifier().getObjectName());
        checkText(resource.comment().orElse(null), "comment");
    }

    @JsonCreator(mode = JsonCreator.Mode.DELEGATING)
    private GetResourceResponse(JsonNode node) {
        checkArgument(
                !node.hasNonNull("version")
                        && !node.hasNonNull("alias")
                        && !node.hasNonNull("uri")
                        && !node.hasNonNull("size")
                        && !node.hasNonNull("lastModifiedTime"),
                "Version fields in logical resource metadata must be absent or null.");
        this.resource = parseResource(node);
    }

    @JsonValue
    public Resource getResource() {
        return resource;
    }

    static Resource parseResource(JsonNode node) {
        checkArgument(node.isObject(), "Expected a resource metadata object.");
        JsonNode identifier = node.path("identifier");
        checkArgument(identifier.isObject(), "Resource identifier must be an object.");
        // textValue returns null for non-strings, including numeric names Jackson would coerce.
        String database = identifier.path("database").textValue();
        String object = identifier.path("object").textValue();
        checkResourcePathSegment(database);
        checkResourcePathSegment(object);
        String type = node.path("resourceType").textValue();
        ResourceType resourceType = ResourceType.fromValue(type);
        checkArgument(resourceType.getValue().equals(type), "Expected a lowercase resource type.");
        return new Resource(
                Identifier.create(database, object), resourceType, optionalString(node, "comment"));
    }

    @Nullable
    static String optionalString(JsonNode node, String field) {
        checkArgument(
                !node.hasNonNull(field) || node.get(field).isTextual(),
                "Resource field '%s' must be a string or null.",
                field);
        String value = node.path(field).textValue();
        checkText(value, field);
        return value;
    }

    static void checkText(@Nullable String value, String field) {
        // A JSON escape can introduce an unpaired surrogate even in a valid UTF-8 response.
        checkArgument(
                value == null || StandardCharsets.UTF_8.newEncoder().canEncode(value),
                "Resource field '%s' must be encodable as UTF-8.",
                field);
    }
}
