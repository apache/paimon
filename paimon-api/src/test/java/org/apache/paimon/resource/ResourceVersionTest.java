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
import org.apache.paimon.fs.Path;
import org.apache.paimon.utils.JsonSerdeUtil;

import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.databind.node.ObjectNode;

import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link ResourceVersion}. */
class ResourceVersionTest {

    private static final Identifier ID = Identifier.create("demo", "weights.bin");
    private static final Resource RESOURCE = new Resource(ID, ResourceType.FILE, "weights");
    private static final ResourceFileSpec FILE =
            new ResourceFileSpec("file:///weights.bin", 42L, 10L);

    @Test
    void testResourceAndFileAreIndependent() {
        Resource resource =
                new Resource(Identifier.create("demo", "library"), ResourceType.JAR, null);
        ResourceFileSpec spec = new ResourceFileSpec("/uploads/42", -1L, -1L);
        ResourceVersion version = new ResourceVersion(resource, 0, null, spec);

        assertThat(version.resource()).isSameAs(resource);
        assertThat(version.fileSpec()).isSameAs(spec);
        assertThat(version.version()).isZero();
        assertThat(version.alias()).isEmpty();
    }

    @Test
    void testVersionsKeepTheirFilesAfterSerialization() throws Exception {
        // The same alias was resolved before and after it moved to version 1.
        ResourceFileSpec firstFile = ResourceFileSpec.fromPath(new Path("model v1"), 4L, 10L);
        ResourceFileSpec secondFile = ResourceFileSpec.fromPath(new Path("model%20v1"), 4L, 10L);
        ResourceVersion first = new ResourceVersion(RESOURCE, 0, "stable", firstFile);
        ResourceVersion second = new ResourceVersion(RESOURCE, 1, "stable", secondFile);

        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (ObjectOutputStream out = new ObjectOutputStream(bytes)) {
            out.writeObject(new ResourceVersion[] {first, second});
        }
        ResourceVersion[] versions;
        try (ObjectInputStream in =
                new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
            versions = (ResourceVersion[]) in.readObject();
        }

        assertThat(versions).containsExactly(first, second);
        assertThat(versions[0].resource()).isSameAs(versions[1].resource()).isEqualTo(RESOURCE);
        assertThat(versions[0].fileSpec().uri()).isEqualTo("model%20v1");
        assertThat(versions[1].fileSpec().uri()).isEqualTo("model%2520v1");
        assertThat(versions[1].version()).isEqualTo(1);
        assertThat(versions[1].alias()).contains("stable");
        Set<ResourceVersion> unique = new HashSet<>(Arrays.asList(versions));
        assertThat(unique.add(first)).isFalse();
        assertThat(unique.add(second)).isFalse();
    }

    @Test
    void testVersionRequiresResourceNonNegativeNumberAndFile() {
        assertThatThrownBy(() -> new ResourceVersion(null, 0, null, FILE))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Resource must not be null");
        assertThatThrownBy(() -> new ResourceVersion(RESOURCE, -1, null, FILE))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("non-negative");
        assertThatThrownBy(() -> new ResourceVersion(RESOURCE, 0, null, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("requires an uploaded file");
    }

    @Test
    void testVersionEquality() {
        ResourceVersion base = new ResourceVersion(RESOURCE, 1, "a", FILE);
        ResourceVersion same =
                new ResourceVersion(
                        new Resource(ID, ResourceType.FILE, "weights"),
                        1,
                        "a",
                        new ResourceFileSpec(FILE.uri(), 42L, 10L));
        assertThat(same).isEqualTo(base);
        assertThat(same.hashCode()).isEqualTo(base.hashCode());

        Set<ResourceVersion> versions = new HashSet<>();
        versions.add(base);
        assertThat(versions.add(same)).isFalse();

        Resource otherId =
                new Resource(
                        Identifier.create("other", "weights.bin"), ResourceType.FILE, "weights");
        Resource otherType = new Resource(ID, ResourceType.ARCHIVE, "weights");
        Resource otherComment = new Resource(ID, ResourceType.FILE, null);
        ResourceFileSpec otherUri = new ResourceFileSpec("file:///other", 42L, 10L);
        ResourceFileSpec otherSize = new ResourceFileSpec(FILE.uri(), 43L, 10L);
        ResourceFileSpec otherTime = new ResourceFileSpec(FILE.uri(), 42L, 11L);
        for (ResourceVersion other :
                new ResourceVersion[] {
                    new ResourceVersion(otherId, 1, "a", FILE),
                    new ResourceVersion(otherType, 1, "a", FILE),
                    new ResourceVersion(otherComment, 1, "a", FILE),
                    new ResourceVersion(RESOURCE, 2, "a", FILE),
                    new ResourceVersion(RESOURCE, 1, null, FILE),
                    new ResourceVersion(RESOURCE, 1, "a", otherUri),
                    new ResourceVersion(RESOURCE, 1, "a", otherSize),
                    new ResourceVersion(RESOURCE, 1, "a", otherTime)
                }) {
            assertThat(same).isNotEqualTo(other);
            assertThat(other).isNotEqualTo(same);
            assertThat(versions.add(other)).isTrue();
        }
    }

    @Test
    void testFlatJsonSharesOnlyLogicalFields() {
        ObjectNode logical =
                JsonSerdeUtil.fromJson(JsonSerdeUtil.toJson(RESOURCE), ObjectNode.class);
        assertThat(logical.get("comment").textValue()).isEqualTo("weights");
        for (int number : new int[] {0, 7}) {
            String alias = number == 0 ? null : "stable";
            ResourceVersion version = new ResourceVersion(RESOURCE, number, alias, FILE);
            ObjectNode expected = logical.deepCopy();
            expected.put("version", number);
            expected.put("alias", alias);
            expected.put("uri", "file:///weights.bin");
            expected.put("size", 42);
            expected.put("lastModifiedTime", 10);
            assertThat(JsonSerdeUtil.fromJson(JsonSerdeUtil.toJson(version), JsonNode.class))
                    .isEqualTo(expected);
        }
    }
}
