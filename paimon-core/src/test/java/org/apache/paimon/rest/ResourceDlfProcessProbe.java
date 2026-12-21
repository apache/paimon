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

import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.options.Options;
import org.apache.paimon.resource.ResourceFileSpec;
import org.apache.paimon.resource.ResourceType;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Arrays;

/**
 * Separate-JVM probe for same-URI replacement and service restart integration tests. The caller
 * must pass the same per-run unique resource.integration.resource value to every JVM in a run.
 */
public class ResourceDlfProcessProbe {
    public static void main(String[] args) throws Exception {
        Options options = new Options();
        options.set(
                "uri", System.getProperty("resource.integration.uri", "http://127.0.0.1:18060"));
        options.set("warehouse", "test_catalog");
        options.set("token.provider", "dlf");
        options.set("dlf.access-key-id", "local-test");
        options.set("dlf.access-key-secret", "local-test");
        options.set("dlf.region", "cn-hangzhou");
        options.set("data-token.enabled", "false");
        String resourceName = System.getProperty("resource.integration.resource");
        org.apache.paimon.utils.Preconditions.checkArgument(
                resourceName != null && !resourceName.trim().isEmpty(),
                "Pass -Dresource.integration.resource=<per-run unique name> to every probe JVM.");
        Identifier id = Identifier.create("demo", resourceName);
        try (RESTCatalog catalog = new RESTCatalog(CatalogContext.create(options))) {
            switch (args[0]) {
                case "create":
                case "replace":
                    Path path = Paths.get(args[1]);
                    long size = Files.size(path);
                    long modified = Files.getLastModifiedTime(path).toMillis();
                    String uri = path.toUri().toString();
                    if ("create".equals(args[0])) {
                        catalog.createResource(id, ResourceType.FILE, "probe", false);
                        catalog.createResourceVersion(
                                id, new ResourceFileSpec(uri, size, modified), "release-a");
                    } else {
                        catalog.updateResourceVersion(
                                id,
                                catalog.getResourceVersionByAlias(id, "release-a").version(),
                                new ResourceFileSpec(uri, size, modified));
                    }
                    break;
                case "read":
                    if (!Arrays.equals(
                            catalog.getResource(id).toBytes(),
                            args[1].getBytes(StandardCharsets.UTF_8))) {
                        throw new IllegalStateException(
                                "Unexpected file contents from a fresh JVM");
                    }
                    break;
                case "drop":
                    catalog.dropResource(id, false);
                    break;
                default:
                    throw new IllegalArgumentException("Unknown probe operation: " + args[0]);
            }
            System.out.println("RESOURCE_PROBE_OK " + args[0]);
        }
    }
}
