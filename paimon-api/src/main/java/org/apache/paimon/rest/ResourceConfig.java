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

import org.apache.paimon.rest.responses.ConfigResponse;
import org.apache.paimon.utils.JsonSerdeUtil;

import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.core.JsonProcessingException;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.databind.cfg.JsonNodeFeature;

import org.apache.hc.core5.http.HttpStatus;

import javax.annotation.Nullable;

import static org.apache.paimon.options.CatalogOptions.CASE_SENSITIVE;
import static org.apache.paimon.rest.RESTCatalogInternalOptions.PREFIX;

/** What the original config response establishes for this client's resource operations. */
enum ResourceConfig {
    UNVERIFIED,
    EXACT,
    CASE_INSENSITIVE;

    static ResourceConfig from(
            HttpClient.Response<ConfigResponse> response,
            @Nullable String local,
            @Nullable String merged) {
        String body = response.configBody;
        if (body == null || merged == null) {
            return UNVERIFIED;
        }

        // The shared string maps lose duplicate keys and scalar types, even before merging.
        JsonNode root;
        try {
            // Keep null-valued members so duplicate detection sees every name.
            root =
                    JsonSerdeUtil.OBJECT_MAPPER_INSTANCE
                            .readerFor(JsonNode.class)
                            .with(JsonNodeFeature.READ_NULL_PROPERTIES)
                            .with(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY)
                            .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                            .readValue(body);
        } catch (JsonProcessingException invalid) {
            return UNVERIFIED;
        }
        if (!root.isObject()) {
            return UNVERIFIED;
        }

        // Follow ConfigResponse.merge precedence and check the prefix actually used for requests.
        JsonNode overrides = root.path("overrides");
        boolean overridden = overrides.has(PREFIX.key());
        boolean httpOk = response.status == HttpStatus.SC_OK;
        String expected = local;
        if (overridden || local == null) {
            if (!httpOk) {
                return UNVERIFIED;
            }
            JsonNode source = overridden ? overrides : root.path("defaults");
            expected = source.path(PREFIX.key()).textValue();
        }
        if (!merged.equals(expected)) {
            return UNVERIFIED;
        }

        // Both the UTF-8 document and the shared binding must carry the server's guarantee.
        if (httpOk
                && "false".equals(overrides.path(CASE_SENSITIVE.key()).textValue())
                && response.value.getOverrides() != null
                && "false".equals(response.value.getOverrides().get(CASE_SENSITIVE.key()))) {
            return CASE_INSENSITIVE;
        }
        return EXACT;
    }
}
