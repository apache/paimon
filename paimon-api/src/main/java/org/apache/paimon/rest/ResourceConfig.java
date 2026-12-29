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

import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.core.JsonParser;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.core.JsonToken;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.databind.JsonNode;

import org.apache.hc.core5.http.HttpStatus;

import javax.annotation.Nullable;

import java.io.IOException;

import static org.apache.paimon.options.CatalogOptions.CASE_SENSITIVE;
import static org.apache.paimon.rest.RESTCatalogInternalOptions.PREFIX;

/** What the original config response establishes for this client's resource operations. */
enum ResourceConfig {
    UNVERIFIED_PREFIX,
    EXACT,
    CASE_INSENSITIVE;

    static ResourceConfig from(
            HttpClient.Response<ConfigResponse> response, @Nullable String local, String merged) {
        String body = response.configBody;
        if (body == null) {
            return UNVERIFIED_PREFIX;
        }

        // The ordinary string-map binding loses duplicate keys and scalar types. Inspect only
        // the two paths that can supply a prefix, including repeated parent objects.
        Prefix overrides = new Prefix();
        Prefix defaults = new Prefix();
        int roots = 0;
        try (JsonParser parser =
                JsonSerdeUtil.OBJECT_MAPPER_INSTANCE.getFactory().createParser(body)) {
            while (parser.nextToken() != null) {
                roots++;
                if (!parser.isExpectedStartObjectToken()) {
                    parser.skipChildren();
                    continue;
                }
                while (parser.nextToken() == JsonToken.FIELD_NAME) {
                    String name = parser.currentName();
                    parser.nextToken();
                    if ("overrides".equals(name)) {
                        overrides.read(parser);
                    } else if ("defaults".equals(name)) {
                        defaults.read(parser);
                    } else {
                        parser.skipChildren();
                    }
                }
            }
        } catch (IOException ignored) {
            return UNVERIFIED_PREFIX;
        }

        boolean singleResponse = response.status == HttpStatus.SC_OK && roots == 1;
        // A higher-priority source can make a malformed default irrelevant. Always check the
        // winning value against the prefix that the merged options will actually put on the wire.
        boolean verified;
        if (overrides.count > 0) {
            verified = singleResponse && overrides.matches(merged);
        } else if (local != null) {
            verified = local.equals(merged);
        } else {
            verified = singleResponse && defaults.matches(merged);
        }
        if (!verified) {
            return UNVERIFIED_PREFIX;
        }

        // A case-insensitivity guarantee requires a wholly unambiguous document.
        if (!singleResponse
                || response.value.getOverrides() == null
                || !"false".equals(response.value.getOverrides().get(CASE_SENSITIVE.key()))) {
            return EXACT;
        }
        try {
            JsonNode root = HttpClient.decode(body, JsonNode.class, HttpClient.RequestMode.STRICT);
            String value = root.path("overrides").path(CASE_SENSITIVE.key()).textValue();
            return "false".equals(value) ? CASE_INSENSITIVE : EXACT;
        } catch (IOException ignored) {
            // An unrelated duplicate key does not invalidate a verified prefix.
            return EXACT;
        }
    }

    private static final class Prefix {
        private int parents;
        private int count;
        @Nullable private String text;

        private void read(JsonParser parser) throws IOException {
            parents++;
            if (!parser.isExpectedStartObjectToken()) {
                parser.skipChildren();
                return;
            }
            while (parser.nextToken() == JsonToken.FIELD_NAME) {
                String name = parser.currentName();
                JsonToken value = parser.nextToken();
                if (PREFIX.key().equals(name)) {
                    count++;
                    text = value == JsonToken.VALUE_STRING ? parser.getText() : null;
                }
                parser.skipChildren();
            }
        }

        private boolean matches(String merged) {
            return parents == 1 && count == 1 && text != null && text.equals(merged);
        }
    }
}
