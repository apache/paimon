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

import org.apache.paimon.utils.JsonSerdeUtil;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link ResourceFileSpec}. */
class ResourceFileSpecTest {

    @Test
    void testFileMetadataRoundTrip() {
        for (ResourceFileSpec spec :
                new ResourceFileSpec[] {
                    new ResourceFileSpec("file:///weights.bin", -1L, -1L),
                    new ResourceFileSpec("/empty", 0L, 0L),
                    new ResourceFileSpec("/large", Long.MAX_VALUE, 1234567890000L)
                }) {
            ResourceFileSpec copy =
                    JsonSerdeUtil.fromJson(JsonSerdeUtil.toJson(spec), ResourceFileSpec.class);
            assertThat(copy).isEqualTo(spec);
            assertThat(copy.hashCode()).isEqualTo(spec.hashCode());
            assertThat(copy.uri()).isEqualTo(spec.uri());
            assertThat(copy.size()).isEqualTo(spec.size());
            assertThat(copy.lastModifiedTime()).isEqualTo(spec.lastModifiedTime());
        }
        ResourceFileSpec base = new ResourceFileSpec("/a", 10L, 20L);
        assertThat(base).isNotEqualTo(new ResourceFileSpec("/b", 10L, 20L));
        assertThat(base).isNotEqualTo(new ResourceFileSpec("/a", 11L, 20L));
        assertThat(base).isNotEqualTo(new ResourceFileSpec("/a", 10L, 21L));
    }

    @Test
    void testInvalidFileMetadata() {
        for (String uri : new String[] {null, "", " "}) {
            assertThatThrownBy(() -> new ResourceFileSpec(uri, 0L, 0L))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        assertThatThrownBy(() -> new ResourceFileSpec("/a", -2L, 0L))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ResourceFileSpec("/a", 0L, -2L))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void testInvalidJsonFieldsAreNotCoerced() {
        for (String json :
                new String[] {
                    "{\"uri\":\"x\"}",
                    "{\"uri\":\"x\",\"size\":null,\"lastModifiedTime\":0}",
                    "{\"uri\":\"x\",\"size\":1.5,\"lastModifiedTime\":0}",
                    "{\"uri\":\"x\",\"size\":0,\"lastModifiedTime\":\"17\"}",
                    "{\"uri\":false,\"size\":0,\"lastModifiedTime\":0}"
                }) {
            assertThatThrownBy(() -> JsonSerdeUtil.fromJson(json, ResourceFileSpec.class))
                    .hasRootCauseInstanceOf(IllegalArgumentException.class);
        }
    }
}
