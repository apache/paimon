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

import org.apache.paimon.resource.Resource;
import org.apache.paimon.resource.ResourceType;
import org.apache.paimon.rest.RequiresResponseValidation;

import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.annotation.JsonCreator;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.annotation.JsonGetter;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.annotation.JsonInclude;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.databind.JsonNode;

import javax.annotation.Nullable;

import java.nio.charset.StandardCharsets;

import static org.apache.paimon.rest.ResourcePaths.checkResourcePathSegment;
import static org.apache.paimon.utils.Preconditions.checkArgument;

/** Logical resource metadata. The database is supplied by the request path. */
public class CreateResourceRequest implements RequiresResponseValidation {

    private final String name;
    private final String resourceType;
    @Nullable private final String comment;

    public CreateResourceRequest(Resource resource) {
        checkArgument(resource != null, "Resource must not be null.");
        checkResourcePathSegment(resource.name());
        this.name = resource.name();
        this.resourceType = resource.resourceType().getValue();
        this.comment = checkedComment(resource.comment().orElse(null));
    }

    @JsonCreator(mode = JsonCreator.Mode.DELEGATING)
    private CreateResourceRequest(JsonNode node) {
        checkArgument(node.isObject(), "Expected a resource creation object.");
        this.name = node.path("name").textValue();
        checkResourcePathSegment(name);
        this.resourceType = node.path("resourceType").textValue();
        checkArgument(
                ResourceType.fromValue(resourceType).getValue().equals(resourceType),
                "Expected a lowercase resource type.");
        checkArgument(
                !node.hasNonNull("comment") || node.get("comment").isTextual(),
                "Resource comment must be a string or null.");
        this.comment = checkedComment(node.path("comment").textValue());
        // The two required fields have been checked above. Only comment may be added.
        checkArgument(
                node.size() == (node.has("comment") ? 3 : 2),
                "Unexpected fields in resource creation request.");
    }

    @Nullable
    private static String checkedComment(@Nullable String comment) {
        checkArgument(
                comment == null || StandardCharsets.UTF_8.newEncoder().canEncode(comment),
                "Resource comment must be encodable as UTF-8.");
        return comment;
    }

    @JsonGetter("name")
    public String getName() {
        return name;
    }

    @JsonGetter("resourceType")
    public String getResourceType() {
        return resourceType;
    }

    @Nullable
    @JsonInclude(JsonInclude.Include.NON_NULL)
    @JsonGetter("comment")
    public String getComment() {
        return comment;
    }

    @Override
    public boolean isRetrySafe() {
        return false;
    }
}
