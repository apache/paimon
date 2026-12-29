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

import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.utils.JsonSerdeUtil;

import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.databind.JsonNode;

import org.junit.jupiter.api.Test;

import java.util.HashSet;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link Resource}. */
class ResourceTest {

    @Test
    void testResourceBeforeFirstUpload() {
        Identifier id = Identifier.create("demo", "library");
        for (ResourceType type : ResourceType.values()) {
            assertThat(ResourceType.fromValue(type.getValue())).isSameAs(type);
            assertThat(ResourceType.fromValue(type.name())).isSameAs(type);
            Resource resource = new Resource(id, type, null);
            assertThat(resource.identifier()).isSameAs(id);
            assertThat(resource.name()).isEqualTo("library");
            assertThat(resource.fullName()).isEqualTo("demo.library");
            assertThat(resource.resourceType()).isSameAs(type);
            assertThat(resource.comment()).isEmpty();

            JsonNode json = JsonSerdeUtil.fromJson(JsonSerdeUtil.toJson(resource), JsonNode.class);
            assertThat(json.fieldNames())
                    .toIterable()
                    .containsExactlyInAnyOrder("identifier", "resourceType", "comment");
            JsonNode identifier = json.get("identifier");
            assertThat(identifier.fieldNames())
                    .toIterable()
                    .containsExactlyInAnyOrder("database", "object");
            assertThat(identifier.get("database").textValue()).isEqualTo("demo");
            assertThat(identifier.get("object").textValue()).isEqualTo("library");
            assertThat(json.get("resourceType").textValue()).isEqualTo(type.getValue());
            assertThat(json.get("comment").isNull()).isTrue();
        }
    }

    @Test
    void testLogicalNamesAreIndependentOfFileExtensions() {
        for (ResourceType type : new ResourceType[] {ResourceType.JAR, ResourceType.PY}) {
            for (String name : new String[] {"library", "library.bin", "library." + type.name()}) {
                Resource resource = new Resource(Identifier.create("demo", name), type, "code");
                assertThat(resource.name()).isEqualTo(name);
                assertThat(resource.comment()).contains("code");
            }
        }
    }

    @Test
    void testResourceEquality() {
        Identifier id = Identifier.create("demo", "weights");
        Resource file = new Resource(id, ResourceType.FILE, "model");
        Resource same =
                new Resource(Identifier.create("demo", "weights"), ResourceType.FILE, "model");
        assertThat(file).isEqualTo(same);
        assertThat(file.hashCode()).isEqualTo(same.hashCode());

        Set<Resource> resources = new HashSet<>();
        resources.add(file);
        assertThat(resources.add(same)).isFalse();
        for (Resource other :
                new Resource[] {
                    new Resource(Identifier.create("other", "weights"), ResourceType.FILE, "model"),
                    new Resource(Identifier.create("demo", "other"), ResourceType.FILE, "model"),
                    new Resource(id, ResourceType.ARCHIVE, "model"),
                    new Resource(id, ResourceType.FILE, null)
                }) {
            assertThat(file).isNotEqualTo(other);
            assertThat(other).isNotEqualTo(file);
            assertThat(resources.add(other)).isTrue();
        }
    }

    @Test
    void testInvalidMetadata() {
        Identifier id = Identifier.create("demo", "library");
        assertThatThrownBy(() -> new Resource(id, null, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Resource type must not be null.");
        assertThatThrownBy(() -> new Resource(null, ResourceType.FILE, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Resource identifier must not be null.");
        for (ResourceType type : ResourceType.values()) {
            assertThatThrownBy(() -> new Resource(Identifier.create("demo", null), type, null))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("Resource name must not be null.");
        }
    }
}
