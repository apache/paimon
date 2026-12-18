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

import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.fs.Path;
import org.apache.paimon.options.Options;

import java.util.AbstractMap;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/** Test {@link RESTTokenTransformerFactory} implementations for {@link RESTTokenFileIOTest}. */
public class TestRESTTokenTransformerFactories {

    static final AtomicInteger CREATE_CALLS = new AtomicInteger();
    static final AtomicInteger TRANSFORM_CALLS = new AtomicInteger();
    static final AtomicReference<Identifier> LAST_IDENTIFIER = new AtomicReference<>();
    static final AtomicReference<Path> LAST_PATH = new AtomicReference<>();
    static final AtomicReference<Map<String, String>> LAST_TAG_INPUT = new AtomicReference<>();

    static void resetCounters() {
        CREATE_CALLS.set(0);
        TRANSFORM_CALLS.set(0);
        LAST_IDENTIFIER.set(null);
        LAST_PATH.set(null);
        LAST_TAG_INPUT.set(null);
    }

    /** Injects proxy options derived from the effective endpoint in the merged token. */
    public static class ProxyInjectingFactory implements RESTTokenTransformerFactory {

        @Override
        public String identifier() {
            return "test-proxy";
        }

        @Override
        public RESTTokenTransformer create(Options options) {
            String services = options.get("test.proxy.services");
            return (identifier, path, token) -> {
                LAST_IDENTIFIER.set(identifier);
                LAST_PATH.set(path);
                Map<String, String> updated = new LinkedHashMap<>(token);
                String endpoint = updated.get("fs.oss.endpoint");
                if (endpoint != null && !endpoint.isEmpty() && services != null) {
                    updated.put("fs.oss.proxy.source", endpoint);
                    updated.put("fs.oss.proxy.services", services);
                    updated.put("fs.oss.https.enable", "false");
                    updated.put("fs.oss.second.level.domain.enable", "false");
                }
                // Return a non-serializable Map view to verify RESTTokenFileIO normalizes it.
                Map<String, String> nonSerializableView =
                        new AbstractMap<String, String>() {
                            @Override
                            public Set<Entry<String, String>> entrySet() {
                                return updated.entrySet();
                            }
                        };
                return nonSerializableView;
            };
        }
    }

    /** Appends a marker entry to test chained transformer ordering. */
    public static class TagAppendingFactory implements RESTTokenTransformerFactory {

        @Override
        public String identifier() {
            return "test-tag";
        }

        @Override
        public RESTTokenTransformer create(Options options) {
            return (identifier, path, token) -> {
                LAST_TAG_INPUT.set(token);
                Map<String, String> updated = new LinkedHashMap<>(token);
                String source = updated.get("fs.oss.proxy.source");
                updated.put("test.tag", identifier.getFullName() + "@" + source);
                return updated;
            };
        }
    }

    /** Counts factory creation and transform invocations across serialization boundaries. */
    public static class CountingFactory implements RESTTokenTransformerFactory {

        @Override
        public String identifier() {
            return "test-counting";
        }

        @Override
        public RESTTokenTransformer create(Options options) {
            CREATE_CALLS.incrementAndGet();
            return (identifier, path, token) -> {
                int count = TRANSFORM_CALLS.incrementAndGet();
                Map<String, String> updated = new LinkedHashMap<>(token);
                updated.put("test.transform.count", String.valueOf(count));
                return updated;
            };
        }
    }

    /** Transformer returning a null token. */
    public static class NullTokenFactory implements RESTTokenTransformerFactory {

        @Override
        public String identifier() {
            return "test-null-token";
        }

        @Override
        public RESTTokenTransformer create(Options options) {
            return (identifier, path, token) -> null;
        }
    }

    /** Transformer returning a token with a null value. */
    public static class NullValueFactory implements RESTTokenTransformerFactory {

        @Override
        public String identifier() {
            return "test-null-value";
        }

        @Override
        public RESTTokenTransformer create(Options options) {
            return (identifier, path, token) -> {
                Map<String, String> updated = new HashMap<>(token);
                updated.put("fs.oss.accessKeySecret", null);
                return updated;
            };
        }
    }

    /** Transformer throwing a runtime failure on transform. */
    public static class FailingFactory implements RESTTokenTransformerFactory {

        @Override
        public String identifier() {
            return "test-failing";
        }

        @Override
        public RESTTokenTransformer create(Options options) {
            return (identifier, path, token) -> {
                if (Boolean.parseBoolean(options.get("test.fail.always"))) {
                    throw new IllegalStateException("proxy discovery unavailable");
                }
                return Collections.singletonMap("ok", "true");
            };
        }
    }

    /** Replaces the whole token with a configured constant, dropping the server properties. */
    public static class ConstantFactory implements RESTTokenTransformerFactory {

        @Override
        public String identifier() {
            return "test-constant";
        }

        @Override
        public RESTTokenTransformer create(Options options) {
            String value = options.get("test.constant.value");
            return (identifier, path, token) -> Collections.singletonMap("test.constant", value);
        }
    }
}
