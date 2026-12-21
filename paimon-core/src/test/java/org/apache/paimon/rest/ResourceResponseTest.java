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

package org.apache.paimon.rest;

import org.apache.paimon.resource.ResourceChange;
import org.apache.paimon.resource.ResourceFileSpec;
import org.apache.paimon.rest.requests.CreateResourceVersionRequest;
import org.apache.paimon.rest.requests.SetResourceVersionAliasRequest;
import org.apache.paimon.rest.requests.UpdateResourceVersionRequest;
import org.apache.paimon.rest.responses.GetResourceResponse;
import org.apache.paimon.rest.responses.GetResourceVersionResponse;
import org.apache.paimon.rest.responses.ListResourceDetailsResponse;
import org.apache.paimon.rest.responses.ListResourceVersionsResponse;
import org.apache.paimon.rest.responses.ListResourcesGloballyResponse;
import org.apache.paimon.rest.responses.ListResourcesResponse;

import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.databind.node.ObjectNode;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ResourceResponseTest {
    private static final String VALID =
            "{\"name\":\"weights.bin\",\"resourceType\":\"file\","
                    + "\"version\":0,\"alias\":null,\"uri\":\"file:///weights.bin\",\"size\":-1,\"lastModifiedTime\":-1}";

    @ParameterizedTest
    @ValueSource(strings = {"123", "true", "1.5", "[]", "{}"})
    void uriAndAliasRequireJsonStrings(String value) {
        String uri = VALID.replace("\"uri\":\"file:///weights.bin\"", "\"uri\":" + value);
        assertThatThrownBy(() -> RESTApi.fromJson(uri, GetResourceResponse.class))
                .hasRootCauseInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> RESTApi.fromJson(uri, GetResourceVersionResponse.class))
                .hasRootCauseInstanceOf(IllegalArgumentException.class);
        String alias = VALID.replace("\"alias\":null", "\"alias\":" + value);
        assertThatThrownBy(() -> RESTApi.fromJson(alias, GetResourceVersionResponse.class))
                .hasRootCauseInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void constructorsRejectInvalidFileMetadataAndVersionNumbers() {
        assertThatThrownBy(
                        () ->
                                new GetResourceResponse(
                                        "weights.bin",
                                        null,
                                        "",
                                        1L,
                                        1L,
                                        "file",
                                        null,
                                        0L,
                                        null,
                                        0L,
                                        null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(
                        () ->
                                new GetResourceResponse(
                                        "weights.bin",
                                        null,
                                        "/weights.bin",
                                        -2L,
                                        1L,
                                        "file",
                                        null,
                                        0L,
                                        null,
                                        0L,
                                        null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(
                        () ->
                                new GetResourceResponse(
                                        "weights.bin",
                                        null,
                                        "/weights.bin",
                                        1L,
                                        1L,
                                        "jar",
                                        null,
                                        0L,
                                        null,
                                        0L,
                                        null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(
                        () ->
                                new GetResourceVersionResponse(
                                        "weights.bin",
                                        null,
                                        "/weights.bin",
                                        1L,
                                        1L,
                                        "file",
                                        null,
                                        0L,
                                        null,
                                        0L,
                                        null,
                                        -1,
                                        null))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void constructedResponsesRoundTripZeroAndUnknownMetadata() throws Exception {
        for (long number : new long[] {0L, -1L}) {
            GetResourceVersionResponse response =
                    new GetResourceVersionResponse(
                            "weights.bin",
                            null,
                            "/weights.bin",
                            number,
                            number,
                            "file",
                            null,
                            0L,
                            null,
                            0L,
                            null,
                            0,
                            null);
            GetResourceVersionResponse restored =
                    RESTApi.fromJson(RESTApi.toJson(response), GetResourceVersionResponse.class);
            assertThat(restored.version()).isZero();
            assertThat(restored.size()).isEqualTo(number);
            assertThat(restored.lastModifiedTime()).isEqualTo(number);
            assertThat(restored.alias()).isNull();
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"null", "2.7", "\"3\"", "true", "-1", "2147483648"})
    void rejectsInvalidVersion(String version) {
        String response = VALID.replace("\"version\":0", "\"version\":" + version);
        assertThatThrownBy(() -> RESTApi.fromJson(response, GetResourceVersionResponse.class))
                .hasMessageContaining("version");
    }

    @ParameterizedTest
    @ValueSource(strings = {"name", "resourceType", "version", "uri", "size", "lastModifiedTime"})
    void requiresFileAndVersionFields(String field) throws Exception {
        ObjectNode node = RESTApi.fromJson(VALID, ObjectNode.class);
        node.remove(field);
        assertThatThrownBy(
                        () -> RESTApi.fromJson(node.toString(), GetResourceVersionResponse.class))
                .isInstanceOf(Exception.class);
        node.putNull(field);
        assertThatThrownBy(
                        () -> RESTApi.fromJson(node.toString(), GetResourceVersionResponse.class))
                .isInstanceOf(Exception.class);
    }

    @Test
    void acceptsActualZeroAndUnknownFileMetadata() throws Exception {
        GetResourceVersionResponse response =
                RESTApi.fromJson(VALID, GetResourceVersionResponse.class);
        assertThat(response.version()).isZero();
        assertThat(response.size()).isEqualTo(-1);
        assertThat(response.lastModifiedTime()).isEqualTo(-1);
        assertThat(response.alias()).isNull();
    }

    @ParameterizedTest
    @ValueSource(strings = {"size", "lastModifiedTime"})
    void rejectsNonIntegralOrOutOfRangeFileMetadata(String field) {
        for (String value : new String[] {"1.5", "true", "\"2\"", "9223372036854775808", "-2"}) {
            String response = VALID.replace("\"" + field + "\":-1", "\"" + field + "\":" + value);
            assertThatThrownBy(() -> RESTApi.fromJson(response, GetResourceVersionResponse.class))
                    .isInstanceOf(Exception.class);
        }
    }

    @Test
    void oldUriChangeRejectsBlankInput() {
        for (String uri : new String[] {null, "", " "}) {
            assertThatThrownBy(() -> ResourceChange.updateUri(uri))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"size", "lastModifiedTime"})
    void ordinaryQueriesAndDetailsRequireFileMetadata(String field) throws Exception {
        ObjectNode node = RESTApi.fromJson(VALID, ObjectNode.class);
        for (String value :
                new String[] {null, "null", "1.5", "true", "\"2\"", "9223372036854775808"}) {
            ObjectNode broken = node.deepCopy();
            if (value == null) {
                broken.remove(field);
            } else {
                broken.set(
                        field,
                        RESTApi.fromJson(
                                value,
                                org.apache.paimon.shade.jackson2.com.fasterxml.jackson.databind
                                        .JsonNode.class));
            }
            assertThatThrownBy(() -> RESTApi.fromJson(broken.toString(), GetResourceResponse.class))
                    .isInstanceOf(Exception.class);
            assertThatThrownBy(
                            () ->
                                    RESTApi.fromJson(
                                            "{\"resources\":[" + broken + "]}",
                                            ListResourceDetailsResponse.class))
                    .isInstanceOf(Exception.class);
        }
        for (long number : new long[] {0L, -1L}) {
            node.put("size", number);
            node.put("lastModifiedTime", number);
            GetResourceResponse resource =
                    RESTApi.fromJson(node.toString(), GetResourceResponse.class);
            assertThat(resource.size()).isEqualTo(number);
            assertThat(resource.lastModifiedTime()).isEqualTo(number);
            ListResourceDetailsResponse details =
                    RESTApi.fromJson(
                            "{\"resources\":[" + node + "]}", ListResourceDetailsResponse.class);
            assertThat(details.data().get(0).size()).isEqualTo(number);
        }
    }

    @Test
    void rejectsNonStringNameOrTypeInvalidAliasAndNullVersionEntries() {
        String nonStringName = VALID.replace("\"name\":\"weights.bin\"", "\"name\":false");
        assertThatThrownBy(() -> RESTApi.fromJson(nonStringName, GetResourceResponse.class))
                .hasRootCauseInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> RESTApi.fromJson(nonStringName, GetResourceVersionResponse.class))
                .hasRootCauseInstanceOf(IllegalArgumentException.class);
        String nonStringType = VALID.replace("\"resourceType\":\"file\"", "\"resourceType\":123");
        assertThatThrownBy(() -> RESTApi.fromJson(nonStringType, GetResourceResponse.class))
                .hasRootCauseInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> RESTApi.fromJson(nonStringType, GetResourceVersionResponse.class))
                .hasRootCauseInstanceOf(IllegalArgumentException.class);
        for (String badAlias : new String[] {"\"../bad\"", "\"..\"", "\".\"", "\"\""}) {
            String invalidAlias = VALID.replace("\"alias\":null", "\"alias\":" + badAlias);
            assertThatThrownBy(
                            () -> RESTApi.fromJson(invalidAlias, GetResourceVersionResponse.class))
                    .hasRootCauseInstanceOf(IllegalArgumentException.class);
        }
        assertThatThrownBy(
                        () ->
                                RESTApi.fromJson(
                                        "{\"versions\":[null]}",
                                        ListResourceVersionsResponse.class))
                .hasRootCauseInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void rejectsMalformedFileSpecRequestsAndListResponses() throws Exception {
        for (String badSpec :
                new String[] {
                    "{\"uri\":\"x\"}",
                    "{\"uri\":\"x\",\"size\":null,\"lastModifiedTime\":null}",
                    "{\"uri\":\"x\",\"size\":1.5,\"lastModifiedTime\":\"17\"}",
                    "{\"uri\":false,\"size\":0,\"lastModifiedTime\":0}"
                }) {
            assertThatThrownBy(() -> RESTApi.fromJson(badSpec, ResourceFileSpec.class))
                    .hasRootCauseInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> RESTApi.fromJson(badSpec, CreateResourceVersionRequest.class))
                    .hasRootCauseInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> RESTApi.fromJson(badSpec, UpdateResourceVersionRequest.class))
                    .hasRootCauseInstanceOf(IllegalArgumentException.class);
        }
        assertThatThrownBy(
                        () ->
                                RESTApi.fromJson(
                                        "{\"alias\":false,\"uri\":\"x\",\"size\":0,\"lastModifiedTime\":0}",
                                        CreateResourceVersionRequest.class))
                .hasRootCauseInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(
                        () ->
                                RESTApi.fromJson(
                                        "{\"alias\":false}", SetResourceVersionAliasRequest.class))
                .hasRootCauseInstanceOf(IllegalArgumentException.class);
        for (String badList :
                new String[] {
                    "{\"resources\":\"ab\"}",
                    "{\"resources\":[false,17,null]}",
                    "{\"resources\":[\"\"]}"
                }) {
            assertThatThrownBy(() -> RESTApi.fromJson(badList, ListResourcesResponse.class))
                    .hasRootCauseInstanceOf(IllegalArgumentException.class);
        }
        for (String badGlobal : new String[] {"{\"resources\":[{}]}", "{\"resources\":[null]}"}) {
            assertThatThrownBy(
                            () -> RESTApi.fromJson(badGlobal, ListResourcesGloballyResponse.class))
                    .hasRootCauseInstanceOf(IllegalArgumentException.class);
        }
        assertThatThrownBy(
                        () ->
                                RESTApi.fromJson(
                                        "{\"resources\":[null],\"nextPageToken\":\"0\"}",
                                        ListResourceDetailsResponse.class))
                .hasRootCauseInstanceOf(IllegalArgumentException.class);
        ListResourceDetailsResponse emptyDetails =
                RESTApi.fromJson(
                        "{\"resources\":[],\"nextPageToken\":\"0\"}",
                        ListResourceDetailsResponse.class);
        assertThat(emptyDetails.data()).isEmpty();
        assertThat(emptyDetails.getNextPageToken()).isEqualTo("0");
    }

    @ParameterizedTest
    @ValueSource(
            strings = {"123", "bad/name.jar", "x$partitions.jar", "\u212a.jar", "\u017fample.jar"})
    void rejectsInvalidResourceNamesAcrossAllResourceResponses(String badName) {
        String resourceJson =
                "{\"name\":\""
                        + badName
                        + "\",\"resourceType\":\"file\",\"uri\":\"file:///x\","
                        + "\"size\":1,\"lastModifiedTime\":1}";
        String versionJson =
                "{\"name\":\""
                        + badName
                        + "\",\"resourceType\":\"file\",\"version\":0,\"alias\":\"stable\","
                        + "\"uri\":\"file:///x\",\"size\":1,\"lastModifiedTime\":1}";
        assertThatThrownBy(() -> RESTApi.fromJson(resourceJson, GetResourceResponse.class))
                .hasRootCauseInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> RESTApi.fromJson(versionJson, GetResourceVersionResponse.class))
                .hasRootCauseInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(
                        () ->
                                RESTApi.fromJson(
                                        "{\"resources\":[" + resourceJson + "]}",
                                        ListResourceDetailsResponse.class))
                .hasRootCauseInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(
                        () ->
                                RESTApi.fromJson(
                                        "{\"resources\":[\"" + badName + "\"]}",
                                        ListResourcesResponse.class))
                .hasRootCauseInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(
                        () ->
                                RESTApi.fromJson(
                                        "{\"resources\":[{\"database\":\"db\",\"object\":\""
                                                + badName
                                                + "\"}]}",
                                        ListResourcesGloballyResponse.class))
                .hasRootCauseInstanceOf(IllegalArgumentException.class);
    }
}
