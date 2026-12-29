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

import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.resource.Resource;
import org.apache.paimon.resource.ResourceFileSpec;
import org.apache.paimon.resource.ResourceType;
import org.apache.paimon.resource.ResourceVersion;
import org.apache.paimon.rest.RESTApi;
import org.apache.paimon.rest.RESTRequest;
import org.apache.paimon.rest.responses.GetResourceResponse;
import org.apache.paimon.rest.responses.GetResourceVersionResponse;

import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.core.JsonProcessingException;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.databind.ObjectReader;

import org.junit.jupiter.api.Test;

import java.util.Arrays;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** JSON binding and validation for resource requests and responses. */
class ResourceRequestTest {

    private static final Resource RESOURCE =
            new Resource(Identifier.create("db", "r"), ResourceType.FILE, null);
    private static final ResourceFileSpec FILE = new ResourceFileSpec("f", -1, -1);

    @Test
    void testRequestFieldsAreClosed() throws JsonProcessingException {
        String create = "{\"name\":\"r\",\"resourceType\":\"jar\"}";
        String fileFields = "\"uri\":\"f\",\"size\":-1,\"lastModifiedTime\":-1";
        assertThat(RESTApi.fromJson(create, CreateResourceRequest.class).isRetrySafe()).isFalse();
        String nullComment = create.replace("}", ",\"comment\":null}");
        assertThat(RESTApi.fromJson(nullComment, CreateResourceRequest.class).getComment())
                .isNull();
        CreateResourceVersionRequest version =
                RESTApi.fromJson("{" + fileFields + "}", CreateResourceVersionRequest.class);
        assertThat(version.isRetrySafe()).isFalse();

        for (String json :
                Arrays.asList(
                        "{}",
                        "{\"name\":7,\"resourceType\":\"jar\"}",
                        "{\"name\":\" \",\"resourceType\":\"jar\"}",
                        "{\"name\":\"r\",\"resourceType\":null}",
                        "{\"name\":\"r\",\"resourceType\":7}",
                        create.replace("jar", "JAR"),
                        create.replace("}", ",\"comment\":\"\\uD800\"}"),
                        "{\"name\":\"\\uDC00\",\"resourceType\":\"jar\"}",
                        "{\"name\":\"r\",\"resourceType\":\"jar\",\"comment\":false}",
                        "{\"name\":\"r\",\"resourceType\":\"jar\",\"database\":null}")) {
            assertThrows(
                    JsonProcessingException.class,
                    () -> RESTApi.fromJson(json, CreateResourceRequest.class),
                    json);
        }
        for (String field :
                Arrays.asList(
                        "identifier", "alias", "name", "version", "resourceType", "retrySafe")) {
            String json = "{" + fileFields + ",\"" + field + "\":null}";
            assertThrows(
                    JsonProcessingException.class,
                    () -> RESTApi.fromJson(json, CreateResourceVersionRequest.class),
                    field);
        }
    }

    @Test
    void testResponseConstructorsEnforceWireIdentity() {
        assertThrows(IllegalArgumentException.class, () -> new CreateResourceRequest(null));
        assertThrows(IllegalArgumentException.class, () -> new CreateResourceVersionRequest(null));
        assertThrows(IllegalArgumentException.class, () -> new GetResourceResponse(null));
        assertThrows(IllegalArgumentException.class, () -> new GetResourceVersionResponse(null));
        for (Identifier id :
                Arrays.asList(
                        Identifier.create(null, "r"),
                        Identifier.create(" ", "r"),
                        Identifier.create("db", "."),
                        Identifier.create("..", "r"))) {
            Resource resource = new Resource(id, ResourceType.JAR, null);
            ResourceVersion version = new ResourceVersion(resource, 0, null, FILE);
            assertThrows(IllegalArgumentException.class, () -> new GetResourceResponse(resource));
            assertThrows(
                    IllegalArgumentException.class, () -> new GetResourceVersionResponse(version));
        }
    }

    @Test
    void testResponseTextPreservesValidUnicode() throws Exception {
        for (String text : Arrays.asList(null, "", " ", ".", "..", "汉", "\uD83D\uDE00", "\uFFFD")) {
            Resource resource = new Resource(RESOURCE.identifier(), ResourceType.FILE, text);
            ResourceVersion version = new ResourceVersion(resource, 0, text, FILE);
            String logical = RESTApi.toJson(new GetResourceResponse(resource));
            String snapshot = RESTApi.toJson(new GetResourceVersionResponse(version));
            Resource parsed = RESTApi.fromJson(logical, GetResourceResponse.class).getResource();
            assertThat(parsed).isEqualTo(resource);
            assertThat(new CreateResourceRequest(parsed).getComment()).isEqualTo(text);
            assertThat(
                            RESTApi.fromJson(snapshot, GetResourceVersionResponse.class)
                                    .getResourceVersion())
                    .isEqualTo(version);
        }
    }

    @Test
    void testResponseConstructorsRejectUnpairedSurrogates() {
        for (String text : Arrays.asList("\uD800", "\uDC00")) {
            Resource resource = new Resource(RESOURCE.identifier(), ResourceType.FILE, text);
            ResourceVersion comment = new ResourceVersion(resource, 0, null, FILE);
            ResourceVersion alias = new ResourceVersion(RESOURCE, 0, text, FILE);
            assertThrows(IllegalArgumentException.class, () -> new GetResourceResponse(resource));
            assertThrows(
                    IllegalArgumentException.class, () -> new GetResourceVersionResponse(comment));
            assertThrows(
                    IllegalArgumentException.class, () -> new GetResourceVersionResponse(alias));
        }
    }

    @Test
    void testStrictReadersCheckOriginalRequestBeforeBinding() throws Exception {
        for (RESTRequest request :
                Arrays.asList(
                        new CreateResourceRequest(RESOURCE),
                        new CreateResourceVersionRequest(FILE))) {
            String json = RESTApi.toJson(request);
            ObjectReader reader =
                    RESTApi.OBJECT_MAPPER
                            .readerFor(request.getClass())
                            .with(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY)
                            .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
            String duplicate = json.substring(0, json.length() - 1) + "," + json.substring(1);
            assertThrows(JsonProcessingException.class, () -> reader.readValue(duplicate));
            assertThrows(JsonProcessingException.class, () -> reader.readValue(json + " {}"));
            // A null root bypasses a delegating creator. The receiver must check it separately.
            assertThat((Object) reader.readValue("null")).isNull();
            assertThat(RESTApi.toJson(reader.readValue(json))).isEqualTo(json);
        }
    }
}
