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

import org.apache.paimon.resource.ResourceFileSpec;
import org.apache.paimon.resource.ResourceVersion;
import org.apache.paimon.rest.RESTResponse;
import org.apache.paimon.utils.JsonSerdeUtil;

import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.annotation.JsonCreator;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.annotation.JsonValue;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.core.JsonProcessingException;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.databind.node.ObjectNode;

import static org.apache.paimon.utils.Preconditions.checkArgument;

/** A complete snapshot of the version just published or selected by a lookup. */
public class GetResourceVersionResponse implements RESTResponse {

    private final ResourceVersion resourceVersion;

    public GetResourceVersionResponse(ResourceVersion resourceVersion) {
        checkArgument(resourceVersion != null, "Resource version must not be null.");
        GetResourceResponse.checkResource(resourceVersion.resource());
        GetResourceResponse.checkText(resourceVersion.alias().orElse(null), "alias");
        this.resourceVersion = resourceVersion;
    }

    @JsonCreator(mode = JsonCreator.Mode.DELEGATING)
    private GetResourceVersionResponse(JsonNode node) throws JsonProcessingException {
        JsonNode version = node.path("version");
        checkArgument(
                version.isIntegralNumber() && version.canConvertToInt() && version.intValue() >= 0,
                "Resource version must be a non-negative 32-bit integer.");
        ObjectNode file = JsonSerdeUtil.OBJECT_MAPPER_INSTANCE.createObjectNode();
        file.set("uri", node.get("uri"));
        file.set("size", node.get("size"));
        file.set("lastModifiedTime", node.get("lastModifiedTime"));
        this.resourceVersion =
                new ResourceVersion(
                        GetResourceResponse.parseResource(node),
                        version.intValue(),
                        GetResourceResponse.optionalString(node, "alias"),
                        JsonSerdeUtil.OBJECT_MAPPER_INSTANCE.treeToValue(
                                file, ResourceFileSpec.class));
    }

    @JsonValue
    public ResourceVersion getResourceVersion() {
        return resourceVersion;
    }
}
