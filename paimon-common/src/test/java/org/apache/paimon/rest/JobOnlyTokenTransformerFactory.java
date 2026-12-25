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

import org.apache.paimon.factories.Factory;
import org.apache.paimon.options.Options;

import java.util.HashMap;
import java.util.Map;
import java.util.ServiceLoader;

/**
 * Transformer factory that is not registered in any service file on the test classpath. {@link
 * RESTTokenFileIOTest} defines it in a job class loader to simulate a plugin shipped only with a
 * job. It reports the context class loader it ran with and whether its own provider is visible to a
 * {@link ServiceLoader} lookup, as a plugin depending on job-only services would need.
 */
public class JobOnlyTokenTransformerFactory implements RESTTokenTransformerFactory {

    static final String IDENTIFIER = "job-only-common";

    @Override
    public String identifier() {
        return IDENTIFIER;
    }

    @Override
    public RESTTokenTransformer create(Options options) {
        String createLoader = contextLoaderName();
        return (identifier, path, token) -> {
            Map<String, String> updated = new HashMap<>(token);
            updated.put("test.job-only", "applied");
            updated.put("test.create-loader", createLoader);
            updated.put("test.transform-loader", contextLoaderName());
            boolean visible = false;
            for (Factory factory : ServiceLoader.load(Factory.class)) {
                visible |= IDENTIFIER.equals(factory.identifier());
            }
            updated.put("test.job-provider-visible", String.valueOf(visible));
            return updated;
        };
    }

    private static String contextLoaderName() {
        ClassLoader loader = Thread.currentThread().getContextClassLoader();
        return loader == null ? "null" : loader.getClass().getName();
    }
}
