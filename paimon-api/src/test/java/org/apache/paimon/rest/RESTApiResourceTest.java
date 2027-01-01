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
import org.apache.paimon.catalog.ModelField;
import org.apache.paimon.catalog.ProviderModelDefinition;
import org.apache.paimon.options.Options;
import org.apache.paimon.resource.Resource;
import org.apache.paimon.resource.ResourceFileSpec;
import org.apache.paimon.resource.ResourceType;
import org.apache.paimon.resource.ResourceVersion;
import org.apache.paimon.rest.exceptions.AlreadyExistsException;
import org.apache.paimon.rest.exceptions.BadRequestException;
import org.apache.paimon.rest.exceptions.ForbiddenException;
import org.apache.paimon.rest.exceptions.NoSuchResourceException;
import org.apache.paimon.rest.exceptions.NotAuthorizedException;
import org.apache.paimon.rest.exceptions.NotImplementedException;
import org.apache.paimon.rest.exceptions.RESTException;
import org.apache.paimon.rest.exceptions.ServiceFailureException;
import org.apache.paimon.rest.exceptions.ServiceUnavailableException;
import org.apache.paimon.rest.requests.CreateModelRequest;
import org.apache.paimon.rest.requests.CreateResourceRequest;
import org.apache.paimon.rest.requests.CreateResourceVersionRequest;
import org.apache.paimon.rest.requests.PolicyRequest;
import org.apache.paimon.rest.responses.ConfigResponse;
import org.apache.paimon.rest.responses.ErrorResponse;
import org.apache.paimon.rest.responses.GetResourceResponse;
import org.apache.paimon.rest.responses.GetResourceVersionResponse;

import org.apache.paimon.shade.guava30.com.google.common.hash.Hashing;
import org.apache.paimon.shade.guava30.com.google.common.io.ByteStreams;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.core.JsonProcessingException;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import javax.annotation.Nullable;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.zip.GZIPOutputStream;

import static org.apache.paimon.options.CatalogOptions.CASE_SENSITIVE;
import static org.apache.paimon.options.CatalogOptions.WAREHOUSE;
import static org.apache.paimon.rest.RESTApi.OBJECT_MAPPER;
import static org.apache.paimon.rest.RESTApi.fromJson;
import static org.apache.paimon.rest.RESTApi.toJson;
import static org.apache.paimon.rest.RESTCatalogInternalOptions.PREFIX;
import static org.apache.paimon.rest.RESTCatalogOptions.DLF_ACCESS_KEY_ID;
import static org.apache.paimon.rest.RESTCatalogOptions.DLF_ACCESS_KEY_SECRET;
import static org.apache.paimon.rest.RESTCatalogOptions.DLF_REGION;
import static org.apache.paimon.rest.RESTCatalogOptions.DLF_SIGNING_ALGORITHM;
import static org.apache.paimon.rest.RESTCatalogOptions.TOKEN_PROVIDER;
import static org.apache.paimon.rest.RESTCatalogOptions.URI;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** Resource registration and lookup through the real HTTP transport and shaded JSON mapper. */
class RESTApiResourceTest {

    private static final Identifier ID = Identifier.create("sales db", "a+b/c%2F");
    private static final Resource RESOURCE = new Resource(ID, ResourceType.JAR, null);
    private static final ResourceFileSpec FILE =
            new ResourceFileSpec("s3://bucket/a%20b%2520.jar", 9007199254740993L, -1);
    private static final ResourceVersion VERSION = new ResourceVersion(RESOURCE, 0, null, FILE);
    private static final String RESOURCES = "/v1/cat%2Fid/databases/sales+db/resources";
    private static final String PATH = RESOURCES + "/a%2Bb%2Fc%252F";
    private static final String VERSIONS = PATH + "/versions";
    private static final String CREATE = "{\"name\":\"a+b/c%2F\",\"resourceType\":\"jar\"}";
    private static final String METADATA =
            "\"identifier\":{\"database\":\"sales db\",\"object\":\"a+b/c%2F\"},\"resourceType\":\"jar\"";
    private static final String FILE_FIELDS =
            "\"uri\":\"s3://bucket/a%20b%2520.jar\",\"size\":9007199254740993,\"lastModifiedTime\":-1";
    private static final String LOGICAL = "{" + METADATA + "}";
    private static final String SNAPSHOT = "{" + METADATA + ",\"version\":0," + FILE_FIELDS + "}";
    private static final String UNKNOWN = "The outcome of the write is unknown.";

    private final Queue<HttpHandler> replies = new ConcurrentLinkedQueue<>();
    private final List<Request> requests = new CopyOnWriteArrayList<>();
    private final ExecutorService executor = Executors.newFixedThreadPool(3);
    private final Options options = new Options();
    private HttpServer server;
    private RESTApi api;

    @BeforeEach
    void setUp() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.setExecutor(executor);
        server.createContext(
                "/",
                exchange -> {
                    try {
                        requests.add(new Request(exchange));
                        HttpHandler next = replies.poll();
                        if (next == null) {
                            respond(exchange, 500, null);
                        } else {
                            next.handle(exchange);
                        }
                    } finally {
                        exchange.close();
                    }
                });
        server.start();
        options.set(URI, "http://127.0.0.1:" + server.getAddress().getPort());
        options.set(PREFIX, "cat/id");
        options.set(TOKEN_PROVIDER, "dlf");
        options.set(DLF_ACCESS_KEY_ID, "ak");
        options.set(DLF_ACCESS_KEY_SECRET, "sk");
        options.set(DLF_REGION, "cn-hangzhou");
        options.set(DLF_SIGNING_ALGORITHM, "openapi-v4");
        api = new RESTApi(options, false);
    }

    @AfterEach
    void tearDown() {
        server.stop(0);
        executor.shutdownNow();
    }

    @Test
    void testPublicationAndSelection() throws Exception {
        reply(200, LOGICAL);
        reply(200, LOGICAL);
        reply(404, "{\"resourceType\":\"RESOURCE_VERSION\",\"resourceName\":\"a+b/c%2F\"}");
        reply(200, SNAPSHOT);
        reply(200, SNAPSHOT);
        reply(200, SNAPSHOT);

        assertThat(api.createResource(RESOURCE)).isEqualTo(RESOURCE);
        assertThat(api.getResource(ID)).isEqualTo(RESOURCE);
        NoSuchResourceException absent =
                assertThrows(NoSuchResourceException.class, () -> api.getLatestResourceVersion(ID));
        assertThat(absent.resourceType()).isEqualTo(ErrorResponse.RESOURCE_TYPE_RESOURCE_VERSION);
        assertThat(absent.resourceName()).isEqualTo(ID.getObjectName());
        assertThat(api.createResourceVersion(ID, FILE)).isEqualTo(VERSION);
        assertThat(api.getResourceVersion(ID, 0)).isEqualTo(VERSION);
        assertThat(api.getLatestResourceVersion(ID)).isEqualTo(VERSION);

        assertThat(requests).hasSize(6);
        assertRequest(0, "POST " + RESOURCES, "CreateResource", CREATE);
        assertRequest(1, "GET " + PATH, "GetResource", null);
        assertRequest(2, "GET " + VERSIONS + "/latest", "GetLatestResourceVersion", null);
        assertRequest(3, "POST " + VERSIONS, "CreateResourceVersion", "{" + FILE_FIELDS + "}");
        assertRequest(4, "GET " + VERSIONS + "/0", "GetResourceVersion", null);
        assertRequest(5, "GET " + VERSIONS + "/latest", "GetLatestResourceVersion", null);
    }

    @Test
    void testTypeIndependentOfNameAndFileExtension() throws Exception {
        Identifier id = Identifier.create("sales db", "library.bin");
        Resource resource = new Resource(id, ResourceType.PY, "分类器");
        ResourceFileSpec file = new ResourceFileSpec("s3://bucket/library.bin", -1, -1);
        ResourceVersion published = new ResourceVersion(resource, 1, null, file);
        reply(200, toJson(resource));
        reply(200, toJson(published));
        reply(200, toJson(published));
        reply(200, toJson(published));
        assertThat(api.createResource(resource)).isEqualTo(resource);
        assertThat(api.createResourceVersion(id, file)).isEqualTo(published);
        assertThrows(RESTException.class, () -> api.getResourceVersion(id, 0));
        assertThat(api.getLatestResourceVersion(id)).isEqualTo(published);
        String versions = RESOURCES + "/library.bin/versions";
        assertThat(requests).hasSize(4);
        assertRequest(
                0,
                "POST " + RESOURCES,
                "CreateResource",
                "{\"name\":\"library.bin\",\"resourceType\":\"py\",\"comment\":\"分类器\"}");
        assertRequest(
                1,
                "POST " + versions,
                "CreateResourceVersion",
                "{\"uri\":\"s3://bucket/library.bin\",\"size\":-1,\"lastModifiedTime\":-1}");
        assertRequest(2, "GET " + versions + "/0", "GetResourceVersion", null);
        assertRequest(3, "GET " + versions + "/latest", "GetLatestResourceVersion", null);
    }

    @Test
    void testVersionBoundsAndOptionalFields() throws Exception {
        Resource resource = new Resource(ID, ResourceType.JAR, "classifier");
        ResourceFileSpec file = new ResourceFileSpec("relative/file.jar", -1, Long.MAX_VALUE);
        ResourceVersion max = new ResourceVersion(resource, Integer.MAX_VALUE, "stable", file);
        reply(200, toJson(new GetResourceResponse(resource)));
        reply(200, toJson(new GetResourceVersionResponse(max)));
        reply(200, toJson(max));
        assertThat(api.createResource(resource)).isEqualTo(resource);
        assertThat(api.createResourceVersion(ID, file)).isEqualTo(max);
        assertThat(api.getResourceVersion(ID, Integer.MAX_VALUE)).isEqualTo(max);
        assertThat(requests.get(2).target).isEqualTo("GET " + VERSIONS + "/2147483647");
        assertThat(fromJson(requests.get(0).body, CreateResourceRequest.class).getComment())
                .isEqualTo("classifier");
        assertThat(fromJson(requests.get(1).body, CreateResourceVersionRequest.class).getFileSpec())
                .isEqualTo(file);
        ResourceFileSpec empty = new ResourceFileSpec("empty", 0, 0);
        reply(200, toJson(new ResourceVersion(resource, 1, null, empty)));
        assertThat(api.createResourceVersion(ID, empty).fileSpec()).isEqualTo(empty);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testOutOfOrderReceipts(boolean sameFile) throws Exception {
        ResourceVersion earlier = sameFile ? new ResourceVersion(RESOURCE, 7, null, FILE) : VERSION;
        String firstReceipt = toJson(earlier);
        CountDownLatch committed = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        replies.add(
                exchange -> {
                    committed.countDown();
                    try {
                        if (release.await(10, TimeUnit.SECONDS)) {
                            respond(exchange, 200, firstReceipt);
                        }
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                });
        ResourceFileSpec nextFile = sameFile ? FILE : new ResourceFileSpec("next.jar", -1, -1);
        ResourceVersion next = new ResourceVersion(RESOURCE, sameFile ? 9 : 1, null, nextFile);
        reply(200, toJson(next));
        CompletableFuture<ResourceVersion> first =
                CompletableFuture.supplyAsync(() -> api.createResourceVersion(ID, FILE), executor);
        try {
            assertThat(committed.await(10, TimeUnit.SECONDS))
                    .as("Timed out waiting for the first publication to reach the server")
                    .isTrue();
            assertThat(api.createResourceVersion(ID, nextFile)).isEqualTo(next);
            assertThat(first)
                    .as("The first receipt must remain blocked until the second returns")
                    .isNotDone();
        } finally {
            release.countDown();
        }
        assertThat(first.get(10, TimeUnit.SECONDS)).isEqualTo(earlier);
        assertThat(requests).hasSize(2);
        assertRequest(0, "POST " + VERSIONS, "CreateResourceVersion", "{" + FILE_FIELDS + "}");
        assertRequest(
                1,
                "POST " + VERSIONS,
                "CreateResourceVersion",
                sameFile
                        ? "{" + FILE_FIELDS + "}"
                        : "{\"uri\":\"next.jar\",\"size\":-1,\"lastModifiedTime\":-1}");
        reply(200, firstReceipt);
        reply(200, toJson(next));
        assertThat(api.getResourceVersion(ID, earlier.version())).isEqualTo(earlier);
        assertThat(api.getLatestResourceVersion(ID)).isEqualTo(next);
        assertThat(requests).hasSize(4);
    }

    @Test
    void testRejectMismatchedLookups() {
        assertInvalidLookup(LOGICAL.replace("sales db", "other"), () -> api.getResource(ID));
        assertInvalidLookup(
                SNAPSHOT.replace("sales db", "other"), () -> api.getResourceVersion(ID, 0));
        assertInvalidLookup(
                SNAPSHOT.replace("a+b/c%2F", "other"), () -> api.getLatestResourceVersion(ID));
        assertInvalidLookup(SNAPSHOT, () -> api.getResourceVersion(ID, 1));
        assertThat(requests).hasSize(4);
    }

    private void assertInvalidLookup(@Nullable String body, ThrowingCallable lookup) {
        reply(200, body);
        assertThatThrownBy(lookup)
                .isExactlyInstanceOf(RESTException.class)
                .hasMessageContaining("requestId:resource-test")
                .hasMessageNotContaining(UNKNOWN);
    }

    @Test
    void testIdentifierComponentsAreOpaque() throws Exception {
        Identifier requested = Identifier.create("a.b", "c");
        Resource other = new Resource(Identifier.create("a", "b.c"), ResourceType.JAR, null);
        reply(200, toJson(other));
        assertThatThrownBy(() -> api.getResource(requested)).isInstanceOf(RESTException.class);
        Identifier id = Identifier.create("a.b", "r$branch_dev");
        Resource resource = new Resource(id, ResourceType.FILE, null);
        reply(200, toJson(resource));
        assertThat(api.getResource(id)).isEqualTo(resource);
        assertThat(requests.get(1).target)
                .isEqualTo("GET /v1/cat%2Fid/databases/a.b/resources/r%24branch_dev");

        // A coercing Identifier binding would make this response match the requested strings.
        reply(200, "{\"identifier\":{\"database\":7,\"object\":42},\"resourceType\":\"jar\"}");
        assertThrows(RESTException.class, () -> api.getResource(Identifier.create("7", "42")));
    }

    @Test
    void testInvalidInputsNeverReachServer() {
        assertThrows(IllegalArgumentException.class, () -> api.createResource(null));
        assertThrows(IllegalArgumentException.class, () -> api.getResource(null));
        assertThrows(IllegalArgumentException.class, () -> api.createResourceVersion(null, FILE));
        assertThrows(IllegalArgumentException.class, () -> api.getResourceVersion(null, 0));
        assertThrows(IllegalArgumentException.class, () -> api.getLatestResourceVersion(null));
        for (String name :
                Arrays.asList(
                        null, "", " \t", "\u2003", "\u001C", ".", "..", "x\uD800", "x\uDC00")) {
            Identifier badDb = Identifier.create(name, "r");
            Identifier badName = Identifier.create("db", name);
            assertThrows(IllegalArgumentException.class, () -> api.getResource(badDb));
            assertThrows(
                    IllegalArgumentException.class, () -> api.getLatestResourceVersion(badName));
            assertThrows(
                    IllegalArgumentException.class,
                    () -> api.createResource(new Resource(badName, ResourceType.JAR, null)));
            assertThrows(
                    IllegalArgumentException.class,
                    () -> api.createResource(new Resource(badDb, ResourceType.JAR, null)));
            assertThrows(
                    IllegalArgumentException.class, () -> api.createResourceVersion(badDb, FILE));
            assertThrows(
                    IllegalArgumentException.class, () -> api.createResourceVersion(badName, FILE));
        }
        for (String comment : Arrays.asList("\uD800", "\uDC00")) {
            assertThrows(
                    IllegalArgumentException.class,
                    () -> api.createResource(new Resource(ID, ResourceType.JAR, comment)));
        }
        assertThrows(IllegalArgumentException.class, () -> api.getResourceVersion(ID, -1));
        assertThrows(IllegalArgumentException.class, () -> api.createResourceVersion(ID, null));
        assertThat(requests).isEmpty();
    }

    @Test
    void testInvalidResourcePrefixPreventsAllFiveOperations() {
        for (String prefix : Arrays.asList("", ".", "..", "c\uD800", "c\uDC00")) {
            options.set(PREFIX, prefix);
            assertRejectsResourcePaths(new RESTApi(options, false));
        }
        assertThat(requests).isEmpty();
        options.set(PREFIX, "valid");
        for (String escaped : Arrays.asList("", ".", "..", "c\\uD800", "c\\uDC00")) {
            assertRejectsResourcePaths(
                    negotiate(200, "{\"overrides\":{\"prefix\":\"" + escaped + "\"}}"));
        }
    }

    private IllegalArgumentException assertRejectsResourcePaths(RESTApi client) {
        int before = requests.size();
        IllegalArgumentException failure =
                assertThrows(IllegalArgumentException.class, () -> client.createResource(RESOURCE));
        assertThrows(IllegalArgumentException.class, () -> client.getResource(ID));
        assertThrows(IllegalArgumentException.class, () -> client.createResourceVersion(ID, FILE));
        assertThrows(IllegalArgumentException.class, () -> client.getResourceVersion(ID, 0));
        assertThrows(IllegalArgumentException.class, () -> client.getLatestResourceVersion(ID));
        assertThat(requests).hasSize(before);
        return failure;
    }

    @Test
    void testServiceRootAndOpaqueSegments() throws Exception {
        String root = options.get(URI);
        for (String suffix :
                Arrays.asList(
                        "/api?route=v1",
                        "/v1/other/databases/db/resources#fragment",
                        "/api?",
                        "/api#")) {
            options.set(URI, root + suffix);
            assertRejectsResourcePaths(new RESTApi(options, false));
        }
        assertThat(requests).isEmpty();
        options.set(URI, root + "/mount/");
        Identifier id = Identifier.create("db?", "a#b");
        Resource resource = new Resource(id, ResourceType.FILE, null);
        for (String prefix : Arrays.asList("a.b", "...", "%2E", "cat%FF")) {
            options.set(PREFIX, prefix);
            RESTApi mounted = new RESTApi(options, false);
            reply(200, toJson(resource));
            assertThat(mounted.getResource(id)).isEqualTo(resource);
            assertThat(requests.get(requests.size() - 1).target)
                    .isEqualTo(
                            "GET /mount/v1/"
                                    + prefix.replace("%", "%25")
                                    + "/databases/db%3F/resources/a%23b");
        }
    }

    @Test
    void testCheckActualServiceRootBeforeSigning() {
        String root = options.get(URI);
        options.set(URI, root + "/entry");
        reply(200, "{\"overrides\":{\"uri\":\"" + root + "/target?route=v1\"}}");
        RESTApi negotiated = new RESTApi(options);
        reply(200, LOGICAL);
        assertThat(negotiated.getResource(ID)).isEqualTo(RESOURCE);
        assertRejectsResourcePaths(new RESTApi(negotiated.options(), false));
        assertTargets(0, "GET /entry/v1/config", "GET /entry" + PATH);
    }

    @Test
    void testLosslessEncodingAndServerComment() throws Exception {
        String text = " ?\uD83D\uDE00%3F ";
        String encoded = "+%3F%F0%9F%98%80%253F+";
        Identifier id = Identifier.create(text, text);
        Resource submitted = new Resource(id, ResourceType.JAR, text);
        Resource created = new Resource(id, ResourceType.JAR, "canonical");
        reply(200, "{\"overrides\":{\"prefix\":\"" + text + "\"}}");
        RESTApi configured = new RESTApi(options);
        reply(200, toJson(created));
        reply(200, toJson(new ResourceVersion(created, 7, null, FILE)));
        assertThat(configured.createResource(submitted)).isEqualTo(created);
        assertThat(configured.createResourceVersion(id, FILE).version()).isEqualTo(7);
        String base = "/v1/" + encoded + "/databases/" + encoded + "/resources";
        assertRequest(
                1,
                "POST " + base,
                "CreateResource",
                "{\"name\":\""
                        + text
                        + "\",\"resourceType\":\"jar\",\"comment\":\""
                        + text
                        + "\"}");
        assertRequest(
                2,
                "POST " + base + "/" + encoded + "/versions",
                "CreateResourceVersion",
                "{" + FILE_FIELDS + "}");
    }

    @Test
    void testConfigWireTypesAndMerge() throws Exception {
        String json =
                "{\"defaults\":{\"prefix\":\"server\"},\"overrides\":{\"case-sensitive\":false}}";
        ConfigResponse config = fromJson(json, ConfigResponse.class);
        // A JSON boolean is still coerced for existing callers of merge and getOverrides.
        assertThat(config.merge(Collections.singletonMap("prefix", "local")))
                .containsEntry("prefix", "local")
                .containsEntry("case-sensitive", "false");
        assertThat(config.getOverrides()).containsEntry("case-sensitive", "false");
    }

    @Test
    void testLegacyPrefixBindingAndErrors() {
        reply(200, "{\"overrides\":{\"prefix\":1.20}}");
        RESTApi numeric = assertDatabasePath("", "1.20");
        assertThat(numeric.options().get(PREFIX)).isEqualTo("1.20");
        assertRejectsResourcePaths(numeric);
        reply(200, "{\"overrides\":{\"prefix\":\"1.20\"}}");
        assertPublication(assertDatabasePath("", "1.20"), "1.20");
        reply(304, null);
        assertThrows(IllegalArgumentException.class, () -> api.getDatabase("db"));
        reply(
                404,
                "{\"resourceType\":\"DATABASE\",\"resourceName\":\"db\",\"message\":\"missing\"}");
        assertThatThrownBy(() -> api.getDatabase("db"))
                .isInstanceOf(NoSuchResourceException.class)
                .hasMessageContaining("missing");
    }

    @Test
    void testRejectUnverifiableEffectivePrefix() {
        String override = "{\"overrides\":{\"prefix\":\"other\"}}";
        for (String config :
                Arrays.asList(
                        "{\"overrides\":{\"prefix\":\"p\",\"prefix\":\"q\"}}",
                        "{\"overrides\":{\"prefix\":\"q\",\"pre\\u0066ix\":\"p\"}}",
                        "{\"overrides\":{\"prefix\":\"p\",\"pre\\u0066ix\":\"p\",\"case-sensitive\":\"false\"}}",
                        "{\"overrides\":{\"prefix\":\"p\"},\"overrides\":{\"prefix\":\"q\"}}",
                        "{\"overrides\":{\"prefix\":\"p\"},\"over\\u0072ides\":{}}",
                        "{\"overrides\":{},\"overrides\":{\"prefix\":\"q\"}}",
                        "{\"overrides\":{\"prefix\":false}}",
                        override + " {}",
                        "{} " + override)) {
            assertRejectsResourcePaths(negotiate(200, config));
        }
        reply(202, override);
        assertRejectsResourcePaths(assertDatabasePath("", "other"));
        assertRejectsResourcePaths(negotiate(202, "{\"overrides\":{\"prefix\":\"cat/id\"}}"));
        reply(202, "{\"extra\":{\"x\":1,\"x\":2}}");
        assertRejectsResourcePaths(assertDatabasePath("", "cat%2Fid"));

        options.set(PREFIX, "1");
        reply(200, "{\"overrides\":{\"prefix\":1}}");
        RESTApi numeric = assertDatabasePath("", "1");
        assertThat(numeric.options().get(PREFIX)).isEqualTo(options.get(PREFIX));
        assertRejectsResourcePaths(numeric);

        options.remove(PREFIX);
        for (String config :
                Arrays.asList(
                        "{\"defaults\":{\"prefix\":\"p\",\"prefix\":\"q\"}}",
                        "{\"defaults\":{\"prefix\":\"p\"},\"defaults\":{\"prefix\":\"q\"}}",
                        "{\"defaults\":{\"prefix\":1.20}}",
                        "{\"defaults\":{\"prefix\":\"x\"}} {}")) {
            assertRejectsResourcePaths(negotiate(200, config));
        }
        assertRejectsResourcePaths(negotiate(202, "{\"defaults\":{\"prefix\":\"x\"}}"));
    }

    @Test
    void testOnlyEffectivePrefixMustBeAString() {
        String defaults = "\"defaults\":{\"prefix\":1.20}";
        assertPublication(negotiate(200, "{" + defaults + "}"), "cat%2Fid");
        assertPublication(negotiate(202, "{\"defaults\":{\"prefix\":\"other\"}}"), "cat%2Fid");
        assertPublication(
                negotiate(200, "{" + defaults + ",\"overrides\":{\"pre\\u0066ix\":\"1.20\"}}"),
                "1.20");
        assertPublication(
                negotiate(
                        200,
                        "{\"over\\u0072ides\":{\"prefix\":\"chosen\"},\"extra\":[{\"x\":1},{\"x\":2}]}"),
                "chosen");
        options.remove(PREFIX);
        assertPublication(negotiate(200, "{\"defaults\":{\"prefix\":\"fallback\"}}"), "fallback");
        assertPublication(
                negotiate(200, "{" + defaults + ",\"overrides\":{\"prefix\":\"chosen\"}}"),
                "chosen");
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testConfigEncoding(boolean gzip) throws IOException {
        // The same bytes C3 A9 name different catalogs in GBK and UTF-8.
        byte[] bytes = "{\"overrides\":{\"prefix\":\"茅\"}}".getBytes(Charset.forName("GBK"));
        assertThat(bytes)
                .isEqualTo("{\"overrides\":{\"prefix\":\"é\"}}".getBytes(StandardCharsets.UTF_8));
        replyEncoded(bytes, "UTF-8", gzip);
        assertPublication(assertDatabasePath("", "%C3%A9"), "%C3%A9");

        replyEncoded(bytes, "GBK", gzip);
        RESTApi gbk = assertDatabasePath("", "%E8%8C%85");
        assertThat(gbk.options().get(PREFIX)).isEqualTo("茅");
        assertRejectsResourcePaths(gbk);

        replyEncoded(bytes, "ISO-8859-1", gzip);
        RESTApi latin = assertDatabasePath("", "%C3%83%C2%A9");
        assertThat(latin.options().get(PREFIX)).isEqualTo("\u00C3\u00A9");
        assertRejectsResourcePaths(latin);

        byte[] utf16 = "{\"overrides\":{\"prefix\":\"p\"}}".getBytes(StandardCharsets.UTF_16LE);
        replyEncoded(utf16, "UTF-16LE", gzip);
        assertRejectsResourcePaths(assertDatabasePath("", "p"));

        byte[] damaged =
                invalidUtf8("{\"overrides\":{\"case-sensitive\":\"false\",\"prefix\":\"cat@\"}}");
        replyEncoded(damaged, "UTF-8", gzip);
        assertRejectsResourcePaths(assertDatabasePath("", "cat%EF%BF%BD"));
    }

    @Test
    void testMatchingPrefixDespiteOtherConfigDifferences() {
        for (String value : Arrays.asList("\uFFFD", "\\uFFFD")) {
            assertPublication(
                    negotiate(200, "{\"overrides\":{\"prefix\":\"cat" + value + "\"}}"),
                    "cat%EF%BF%BD");
        }
        for (String prefix : Arrays.asList("p", "\\u00e9")) {
            replyWithConflictingCharset(
                    "{\"overrides\":{\"prefix\":\"" + prefix + "\",\"note\":\"é\"}}");
            String path = prefix.equals("p") ? "p" : "%C3%A9";
            RESTApi configured = assertDatabasePath("", path);
            assertThat(configured.options().get("note")).isEqualTo("\u00C3\u00A9");
            assertPublication(configured, path);
        }
    }

    private void assertTargets(int start, String... targets) {
        assertThat(requests.subList(start, requests.size()))
                .extracting(r -> r.target)
                .containsExactly(targets);
    }

    private RESTApi negotiate(int status, String body) {
        int start = requests.size();
        reply(status, body);
        RESTApi configured = new RESTApi(options);
        assertTargets(start, "GET /v1/config");
        return configured;
    }

    private RESTApi assertDatabasePath(String query, String encodedPrefix) {
        int start = requests.size();
        RESTApi configured = new RESTApi(options);
        reply(200, "{\"name\":\"db\"}");
        assertThat(configured.getDatabase("db").getName()).isEqualTo("db");
        assertTargets(
                start, "GET /v1/config" + query, "GET /v1/" + encodedPrefix + "/databases/db");
        return configured;
    }

    private void assertPublication(RESTApi configured, String encodedPrefix) {
        int start = requests.size();
        reply(200, SNAPSHOT);
        assertThat(configured.createResourceVersion(ID, FILE)).isEqualTo(VERSION);
        assertTargets(start, "POST " + VERSIONS.replace("cat%2Fid", encodedPrefix));
    }

    @Test
    void testShortConfigBody() {
        byte[] config = "{\"overrides\":{\"prefix\":\"other\"}}".getBytes(StandardCharsets.UTF_8);
        for (int status : Arrays.asList(200, 202)) {
            replyBytes(status, config, config.length + 1);
            assertReadFailure(status, RESTException.class, () -> new RESTApi(options));
        }
        assertTargets(0, "GET /v1/config", "GET /v1/config");
    }

    @Test
    void testResourceReceiptIgnoresConflictingCharset() throws Exception {
        reply(200, "{\"overrides\":{\"case-sensitive\":\"false\"}}");
        RESTApi configured = new RESTApi(options);
        Resource canonical = new Resource(Identifier.create("db", "É"), ResourceType.PY, "模型");
        ResourceVersion version = new ResourceVersion(canonical, 0, null, FILE);
        replyWithConflictingCharset(toJson(version));
        assertThat(configured.createResourceVersion(Identifier.create("db", "é"), FILE))
                .isEqualTo(version);
        assertTargets(
                0, "GET /v1/config", "POST /v1/cat%2Fid/databases/db/resources/%C3%A9/versions");
    }

    @Test
    void testConfigErrorUsesDeclaredCharsetOnlyForCompleteBody() {
        byte[] bytes =
                "{\"resourceType\":\"DATABASE\",\"resourceName\":\"café\",\"message\":\"café\"}"
                        .getBytes(StandardCharsets.ISO_8859_1);
        replies.add(exchange -> respondBytes(exchange, 404, bytes, bytes.length, "ISO-8859-1"));
        NoSuchResourceException missing =
                assertThrows(NoSuchResourceException.class, () -> new RESTApi(options));
        assertThat(missing.resourceType()).isEqualTo("DATABASE");
        assertThat(missing.resourceName()).isEqualTo("café");
        assertThat(missing).hasMessage("café requestId:resource-test");

        replies.add(exchange -> respondBytes(exchange, 404, bytes, bytes.length + 1, "ISO-8859-1"));
        replies.add(exchange -> respondBytes(exchange, 404, bytes, bytes.length, "ISO-8859-1"));
        assertThat(assertReadFailure(404, RESTException.class, () -> new RESTApi(options)))
                .hasMessageNotContaining("caf");
        NoSuchResourceException unreadable =
                assertReadFailure(404, NoSuchResourceException.class, () -> api.getResource(ID));
        assertThat(unreadable.resourceType()).isEmpty();
        assertThat(unreadable.resourceName()).isEmpty();
        assertThat(unreadable).hasMessageNotContaining("caf");
        assertTargets(0, "GET /v1/config", "GET /v1/config", "GET " + PATH);
    }

    @Test
    void testOnlyStrictRequestsClassifyIncompleteErrorsByStatus() {
        assertErrorClassification(403, ForbiddenException.class);
        assertErrorClassification(404, NoSuchResourceException.class);
        assertErrorClassification(409, AlreadyExistsException.class);
        assertErrorClassification(500, ServiceFailureException.class);
    }

    private void assertErrorClassification(int status, Class<? extends RESTException> type) {
        int start = requests.size();
        byte[] bytes = "{\"message\":\"private\"}".getBytes(StandardCharsets.UTF_8);
        replyBytes(status, bytes, bytes.length);
        assertThatThrownBy(() -> new RESTApi(options))
                .isExactlyInstanceOf(type)
                .hasMessageContaining("requestId:resource-test");
        replyBytes(status, bytes, bytes.length + 11);
        assertThat(assertReadFailure(status, RESTException.class, () -> new RESTApi(options)))
                .hasMessageNotContaining(UNKNOWN);
        replyBytes(status, bytes, bytes.length + 11);
        assertThat(assertReadFailure(status, type, () -> api.getResource(ID)))
                .hasMessageNotContaining(UNKNOWN);
        assertTargets(start, "GET /v1/config", "GET /v1/config", "GET " + PATH);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testLossyWarehouseCannotRouteResources(boolean high) {
        options.set(WAREHOUSE, high ? "w\uD800" : "w\uDC00");
        reply(200, "{\"overrides\":{\"prefix\":\"p\"}}");
        assertRejectsResourcePaths(assertDatabasePath("?warehouse=w%3F", "p"));

        // The merged warehouse can look exactly like a valid query even after lossy encoding.
        reply(200, "{\"overrides\":{\"prefix\":\"p\",\"warehouse\":\"w?\"}}");
        RESTApi configured = assertDatabasePath("?warehouse=w%3F", "p");
        assertThat(configured.options().get(WAREHOUSE)).isEqualTo("w?");
        assertRejectsResourcePaths(configured);
    }

    @Test
    void testOnlyWarehouseSentInConfigQueryMatters() {
        String config = "{\"overrides\":{\"prefix\":\"p\",\"warehouse\":\"w\\uD800\"}}";
        options.set(WAREHOUSE, "w?");
        reply(200, config);
        RESTApi configured = assertDatabasePath("?warehouse=w%3F", "p");
        assertThat(configured.options().get(WAREHOUSE)).isEqualTo("w\uD800");
        assertPublication(configured, "p");
        options.set(WAREHOUSE, "w\uD83D\uDE00");
        reply(200, config);
        assertPublication(assertDatabasePath("?warehouse=w%F0%9F%98%80", "p"), "p");
        options.set(WAREHOUSE, "");
        reply(200, config);
        assertPublication(assertDatabasePath("", "p"), "p");

        options.set(WAREHOUSE, "w\uD800");
        int before = requests.size();
        assertPublication(new RESTApi(options, false), "cat%2Fid");
        assertThat(requests).hasSize(before + 1);
    }

    @Test
    void testAmbiguousConfigBlocksOnlyResourceRequests() {
        String defaults = "\"defaults\":{\"prefix\":1.20,\"prefix\":\"other\"}";
        String insensitive = "{\"overrides\":{\"case-sensitive\":\"false\"}}";
        String sensitive = "{\"overrides\":{\"case-sensitive\":\"true\"}}";
        options.set(CASE_SENSITIVE, false);
        for (String body :
                Arrays.asList(
                        "{" + defaults + "}",
                        "{\"extra\":{\"x\":\"private\",\"x\":\"private\"}}",
                        "{\"extra\":{\"x\":null,\"x\":null}}",
                        "{\"extra\":[{\"x\":1,\"\\u0078\":2}]}",
                        "{\"overrides\":{\"case-sensitive\":\"true\",\"case-sensitive\":\"false\"}}",
                        "{\"overrides\":{\"case-sensitive\":\"false\",\"case-sensitive\":\"true\"}}",
                        "{\"overrides\":{},\"overrides\":{\"case-sensitive\":\"false\"}}",
                        "{\"defaults\":{\"k\":\"1\",\"k\":\"2\"},\"overrides\":{\"case-sensitive\":\"false\"}}",
                        "{\"defaults\":{\"prefix\":\"p\",\"prefix\":\"q\"},\"overrides\":{\"case-sensitive\":\"false\"}}",
                        "{\"extra\":{\"x\":1,\"x\":2},\"overrides\":{\"prefix\":\"cat/id\",\"case-sensitive\":\"false\"}}",
                        "{\"overrides\":{\"prefix\":\"cat/id\",\"k\":\"1\",\"k\":\"2\",\"case-sensitive\":\"false\"}}",
                        insensitive + sensitive,
                        sensitive + insensitive,
                        "{} {}")) {
            assertAmbiguousConfig(body, "cat%2Fid");
        }
        assertAmbiguousConfig(
                "{" + defaults + ",\"overrides\":{\"pre\\u0066ix\":\"1.20\"}}", "1.20");
        assertAmbiguousConfig(
                "{\"overrides\":{\"k\":\"a\",\"k\":\"b\",\"prefix\":\"chosen\"}}", "chosen");
        assertAmbiguousConfig("{\"overrides\":{\"prefix\":null,\"prefix\":\"chosen\"}}", "chosen");
        options.remove(PREFIX);
        assertAmbiguousConfig("{" + defaults + ",\"overrides\":{\"prefix\":\"chosen\"}}", "chosen");
    }

    private void assertAmbiguousConfig(String body, String encodedPrefix) {
        reply(200, body);
        RESTApi configured = assertDatabasePath("", encodedPrefix);
        assertThat(assertRejectsResourcePaths(configured))
                .hasMessage("Resource request not sent. Cannot verify catalog configuration.")
                .hasNoCause();
    }

    @Test
    void testUnconfirmedCaseInsensitivityRequiresExactMatch() throws Exception {
        Resource canonical =
                new Resource(Identifier.create("sales db", "A+B/C%2F"), ResourceType.JAR, null);
        String receipt = toJson(new ResourceVersion(canonical, 42, null, FILE));
        options.set(CASE_SENSITIVE, false);
        for (RESTApi configured :
                Arrays.asList(
                        negotiate(200, "{}"),
                        negotiate(202, "{\"overrides\":{\"case-sensitive\":\"false\"}}"))) {
            reply(200, receipt);
            assertUnknownWrite(VERSIONS, () -> configured.createResourceVersion(ID, FILE));
            int start = requests.size();
            assertInvalidLookup(toJson(canonical), () -> configured.getResource(ID));
            reply(200, LOGICAL);
            assertThat(configured.getResource(ID)).isEqualTo(RESOURCE);
            assertTargets(start, "GET " + PATH, "GET " + PATH);
        }
    }

    @Test
    void testRenegotiateWithOriginalOptionsAfterRoutingRejection() {
        Options original = new Options(options.toMap());
        RESTApi duplicatePrefix =
                negotiate(200, "{\"overrides\":{\"prefix\":\"p\",\"prefix\":\"q\"}}");
        RESTApi pendingConfig = negotiate(202, "{\"overrides\":{\"prefix\":\"p\"}}");
        replyWithConflictingCharset("{\"overrides\":{\"prefix\":\"é\"}}");
        RESTApi conflictingCharset = assertDatabasePath("", "%C3%83%C2%A9");
        options.set(WAREHOUSE, "w\uD800");
        reply(200, "{\"overrides\":{\"prefix\":\"p\",\"warehouse\":\"w?\"}}");
        RESTApi lossyWarehouse = assertDatabasePath("?warehouse=w%3F", "p");

        List<RESTApi> rejected =
                Arrays.asList(duplicatePrefix, pendingConfig, conflictingCharset, lossyWarehouse);
        rejected.forEach(this::assertRejectsResourcePaths);

        int start = requests.size();
        reply(200, "{}");
        reply(200, SNAPSHOT);
        assertThat(new RESTApi(original).createResourceVersion(ID, FILE)).isEqualTo(VERSION);
        assertTargets(start, "GET /v1/config", "POST " + VERSIONS);
        rejected.forEach(this::assertRejectsResourcePaths);
    }

    @Test
    void testReconstructionCanChangeServiceAndPromoteDefaults() {
        String root = options.get(URI);
        options.set(URI, root + "/entry");
        options.remove(PREFIX);
        reply(
                200,
                "{\"defaults\":{\"prefix\":\"p\"},\"overrides\":{\"uri\":\""
                        + root
                        + "/target\"}}");
        RESTApi first = new RESTApi(options);
        String next = "{\"defaults\":{\"prefix\":\"q\"}}";
        for (Options source : Arrays.asList(first.options(), options)) {
            reply(200, next);
            RESTApi negotiated = new RESTApi(source, true);
            reply(200, LOGICAL);
            assertThat(negotiated.getResource(ID)).isEqualTo(RESOURCE);
        }
        for (RESTApi client : Arrays.asList(first, new RESTApi(first.options(), false), first)) {
            reply(200, LOGICAL);
            assertThat(client.getResource(ID)).isEqualTo(RESOURCE);
        }
        String entry = "GET /entry" + PATH.replace("cat%2Fid", "p");
        String target = "GET /target" + PATH.replace("cat%2Fid", "p");
        assertTargets(
                0,
                "GET /entry/v1/config",
                "GET /target/v1/config",
                target,
                "GET /entry/v1/config",
                "GET /entry" + PATH.replace("cat%2Fid", "q"),
                entry,
                target,
                entry);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testFirstWriteAfterReconstructionNeedsCanonicalSpelling(boolean passCanonicalName)
            throws Exception {
        reply(200, "{\"overrides\":{\"case-sensitive\":\"false\"}}");
        RESTApi negotiated = new RESTApi(options);
        Resource canonical =
                new Resource(Identifier.create("SALES DB", "A+B/C%2F"), ResourceType.JAR, null);
        reply(200, toJson(canonical));
        Resource created = negotiated.createResource(RESOURCE);
        ResourceVersion receipt = new ResourceVersion(canonical, 0, null, FILE);
        RESTApi rebuilt = new RESTApi(negotiated.options(), false);
        reply(200, toJson(receipt));
        if (passCanonicalName) {
            assertThat(rebuilt.createResourceVersion(created.identifier(), FILE))
                    .isEqualTo(receipt);
        } else {
            assertThatThrownBy(() -> rebuilt.createResourceVersion(ID, FILE))
                    .isInstanceOf(RESTException.class)
                    .hasMessageContaining("requestId:resource-test");
        }
        assertTargets(
                0,
                "GET /v1/config",
                "POST " + RESOURCES,
                passCanonicalName
                        ? "POST /v1/cat%2Fid/databases/SALES+DB/resources/A%2BB%2FC%252F/versions"
                        : "POST " + VERSIONS);
    }

    @Test
    void testOnlyServerOverridesCanRelaxResourceMatching() throws Exception {
        Identifier lower = Identifier.create("db", "foo");
        Resource upper = new Resource(Identifier.create("db", "Foo"), ResourceType.FILE, null);
        String snapshot = toJson(new ResourceVersion(upper, 0, null, FILE));
        options.set(CASE_SENSITIVE, false);
        RESTApi local = new RESTApi(options, false);
        reply(200, snapshot);
        assertThrows(RESTException.class, () -> local.getResourceVersion(lower, 0));

        List<String> configs =
                Arrays.asList(
                        "{}",
                        "{\"defaults\":{\"case-sensitive\":\"false\"}}",
                        "{\"overrides\":{\"allow-upper-case\":\"false\"}}",
                        "{\"overrides\":{\"allow-upper-case\":\"true\"}}",
                        "{\"overrides\":{\"case-sensitive\":\"true\",\"allow-upper-case\":\"false\"}}",
                        "{\"overrides\":{\"case-sensitive\":null}}",
                        "{\"overrides\":{\"case-sensitive\":false}}",
                        "{\"overrides\":{\"case-sensitive\":\"invalid\"}}");
        for (String config : configs) {
            RESTApi configured = negotiate(200, config);
            reply(200, snapshot);
            assertThrows(
                    RESTException.class, () -> configured.getResourceVersion(lower, 0), config);
        }
        assertThat(requests).hasSize(1 + configs.size() * 2);
    }

    @Test
    void testServerOverridePreservesCanonicalSpelling() throws Exception {
        options.set(CASE_SENSITIVE, true);
        reply(200, "{\"overrides\":{\"case-sensitive\":\"false\",\"allow-upper-case\":\"true\"}}");
        RESTApi configured = new RESTApi(options);
        Identifier requested = Identifier.create("SALES", "ÄI");
        Resource canonical = new Resource(Identifier.create("Sales", "äi"), ResourceType.JAR, null);
        ResourceVersion version = new ResourceVersion(canonical, 0, null, FILE);
        reply(200, toJson(canonical));
        reply(200, toJson(canonical));
        reply(200, toJson(version));
        reply(200, toJson(version));
        reply(200, toJson(version));
        assertThat(configured.createResource(new Resource(requested, ResourceType.JAR, null)))
                .isEqualTo(canonical);
        assertThat(configured.getResource(requested)).isEqualTo(canonical);
        assertThat(configured.createResourceVersion(requested, FILE)).isEqualTo(version);
        assertThat(configured.getResourceVersion(requested, 0)).isEqualTo(version);
        assertThat(configured.getLatestResourceVersion(requested)).isEqualTo(version);
        String collection = "/v1/cat%2Fid/databases/SALES/resources";
        String path = collection + "/%C3%84I";
        assertTargets(
                0,
                "GET /v1/config",
                "POST " + collection,
                "GET " + path,
                "POST " + path + "/versions",
                "GET " + path + "/versions/0",
                "GET " + path + "/versions/latest");

        // Locale.ROOT distinguishes dotted and dotless i, unlike equalsIgnoreCase.
        reply(200, toJson(canonical));
        assertThrows(
                RESTException.class,
                () -> configured.getResource(Identifier.create("sales", "äı")));
        // Reusing merged options without the original override does not carry that guarantee.
        reply(200, toJson(canonical));
        RESTApi reused = new RESTApi(configured.options(), false);
        assertThrows(RESTException.class, () -> reused.getResource(requested));
    }

    @Test
    void testEscapedSurrogatesInResponseText() throws Exception {
        for (String escape : Arrays.asList("\\uD800", "\\uDC00")) {
            String field = ",\"comment\":\"" + escape + "\"}";
            String logical = "{" + METADATA + field;
            assertThrows(
                    JsonProcessingException.class,
                    () -> fromJson(logical, GetResourceResponse.class));
            for (String name : Arrays.asList("comment", "alias")) {
                String version =
                        SNAPSHOT.replace(
                                "\"version\":0",
                                "\"version\":0,\"" + name + "\":\"" + escape + "\"");
                assertThrows(
                        JsonProcessingException.class,
                        () -> fromJson(version, GetResourceVersionResponse.class));
            }
            assertInvalidLookup(logical, () -> api.getResource(ID));
        }
        reply(200, "{" + METADATA + ",\"comment\":\"\\uD83D\\uDE00\"}");
        assertThat(new CreateResourceRequest(api.getResource(ID)).getComment())
                .isEqualTo("\uD83D\uDE00");
    }

    @Test
    void testLogicalResponseRequiresUncoercedMetadata() {
        for (String body :
                Arrays.asList(
                        "{}",
                        "[]",
                        "null",
                        "",
                        "not JSON",
                        "{\"name\":\"a+b/c%2F\",\"resourceType\":\"jar\"}",
                        "{\"identifier\":[],\"resourceType\":\"jar\"}",
                        LOGICAL.replace("\"database\":\"sales db\",", ""),
                        LOGICAL.replace(",\"object\":\"a+b/c%2F\"", ""),
                        LOGICAL.replace("\"sales db\"", "null"),
                        LOGICAL.replace("\"sales db\"", "7"),
                        LOGICAL.replace("\"a+b/c%2F\"", "42"),
                        LOGICAL.replace("sales db", " "),
                        LOGICAL.replace("a+b/c%2F", ".."),
                        LOGICAL.replace("\"jar\"", "true"),
                        LOGICAL.replace("jar", "JAR"),
                        LOGICAL.replace("jar", "unknown"),
                        "{" + METADATA + ",\"comment\":1}",
                        "{" + METADATA + ",\"resourceType\":\"jar\"}",
                        LOGICAL + " {}")) {
            reply(200, body);
            assertThrows(RESTException.class, () -> api.getResource(ID), body);
        }
        reply(200, "{" + METADATA + ",\"comment\":null,\"future\":1}");
        assertThat(api.getResource(ID)).isEqualTo(RESOURCE);
    }

    @Test
    void testLogicalResourceAllowsOnlyNullVersionFields() {
        reply(200, "{" + METADATA + ",\"version\":null,\"uri\":null}");
        assertThat(api.createResource(RESOURCE)).isEqualTo(RESOURCE);
        reply(
                200,
                "{"
                        + METADATA
                        + ",\"version\":null,\"alias\":null,\"uri\":null"
                        + ",\"size\":null,\"lastModifiedTime\":null}");
        assertThat(api.getResource(ID)).isEqualTo(RESOURCE);

        for (String fields :
                Arrays.asList(
                        "\"version\":0",
                        "\"alias\":\"\"",
                        "\"uri\":\"file.jar\"",
                        "\"size\":-1",
                        "\"lastModifiedTime\":0",
                        "\"version\":0,\"version\":null")) {
            assertInvalidLookup("{" + METADATA + "," + fields + "}", () -> api.getResource(ID));
        }
    }

    @Test
    void testDuplicateIdentifierKeysAreRejectedInEitherOrder() {
        for (String field : Arrays.asList("\"object\":\"a+b/c%2F\"", "\"database\":\"sales db\"")) {
            String other = field.substring(0, field.indexOf(':')) + ":\"other\"";
            for (String duplicate : Arrays.asList(other + "," + field, field + "," + other)) {
                reply(200, LOGICAL.replace(field, duplicate));
                assertThrows(RESTException.class, () -> api.getResource(ID));
                reply(200, SNAPSHOT.replace(field, duplicate));
                assertThrows(RESTException.class, () -> api.getLatestResourceVersion(ID));
            }
        }
    }

    @Test
    void testVersionResponseRejectsCoercion() {
        for (String token :
                Arrays.asList("null", "\"0\"", "0.0", "0.5", "0e0", "-1", "2147483648", "true")) {
            reply(200, SNAPSHOT.replace("\"version\":0", "\"version\":" + token));
            assertThrows(RESTException.class, () -> api.getLatestResourceVersion(ID), token);
        }
        for (String body :
                Arrays.asList(
                        SNAPSHOT.replace("\"version\":0,", ""),
                        SNAPSHOT.replace("\"jar\"", "\"JAR\""),
                        SNAPSHOT.replace("\"version\":0", "\"version\":0,\"comment\":false"),
                        SNAPSHOT.replace("\"version\":0", "\"version\":1,\"version\":0"),
                        SNAPSHOT.replace("\"version\":0", "\"version\":0,\"alias\":true"),
                        SNAPSHOT.replace("s3://bucket", "s3://bucket?secret="),
                        SNAPSHOT.replace("\"" + FILE.uri() + "\"", "123"),
                        SNAPSHOT.replace("\"size\":9007199254740993,", ""),
                        SNAPSHOT.replace(",\"lastModifiedTime\":-1", ""),
                        SNAPSHOT.replace("\"sales db\"", "false"))) {
            reply(200, body);
            assertThatThrownBy(() -> api.getLatestResourceVersion(ID))
                    .isInstanceOf(RESTException.class)
                    .hasMessageNotContaining("bucket");
        }
        reply(
                200,
                SNAPSHOT.replace(
                        "\"version\":0",
                        "\"version\":0,\"comment\":null,\"alias\":null,\"future\":[]"));
        assertThat(api.getLatestResourceVersion(ID)).isEqualTo(VERSION);
    }

    @Test
    void testFileUriRoundTrips() throws Exception {
        for (String uri :
                Arrays.asList(
                        "file://localhost/models//v1", "s3://bucket/a%2Fb", "s3://bucket/%FF")) {
            ResourceFileSpec file = new ResourceFileSpec(uri, FILE.size(), FILE.lastModifiedTime());
            reply(200, SNAPSHOT.replace(FILE.uri(), uri));
            assertThat(api.createResourceVersion(ID, file).fileSpec()).isEqualTo(file);
            assertThat(
                            fromJson(
                                            requests.get(requests.size() - 1).body,
                                            CreateResourceVersionRequest.class)
                                    .getFileSpec()
                                    .uri())
                    .isEqualTo(uri);
        }
        for (String uri :
                Arrays.asList("s3://bucket/models//v1", "file://other/path", "file:///a%FF")) {
            String json = "{" + FILE_FIELDS.replace(FILE.uri(), uri) + "}";
            assertThrows(
                    JsonProcessingException.class,
                    () -> fromJson(json, CreateResourceVersionRequest.class));
            reply(200, SNAPSHOT.replace(FILE.uri(), uri));
            assertThatThrownBy(() -> api.getLatestResourceVersion(ID))
                    .isInstanceOf(RESTException.class)
                    .hasMessageNotContaining(uri);
        }
    }

    @Test
    void testBothDirectionsUseStrictFileFields() {
        for (String token :
                Arrays.asList(
                        "null",
                        "\"1\"",
                        "0.5",
                        "0.0",
                        "1e0",
                        "0e0",
                        "-2",
                        "18446744073709551616")) {
            for (String original : Arrays.asList("9007199254740993", "-1")) {
                String fields = FILE_FIELDS.replace(original, token);
                assertThrows(
                        JsonProcessingException.class,
                        () -> fromJson("{" + fields + "}", CreateResourceVersionRequest.class),
                        fields);
                reply(200, "{" + METADATA + ",\"version\":0," + fields + "}");
                assertThrows(RESTException.class, () -> api.getLatestResourceVersion(ID), fields);
            }
        }
    }

    @Test
    void testDirectPostsAreRejectedBeforeSending() {
        RESTClient client = new HttpClient(options.get(URI));
        assertRejected(
                client, RESOURCES, new CreateResourceRequest(RESOURCE), GetResourceResponse.class);
        assertRejected(
                client,
                VERSIONS,
                new CreateResourceVersionRequest(FILE),
                GetResourceVersionResponse.class);
        assertThat(requests).isEmpty();
    }

    private static void assertRejected(
            RESTClient client,
            String path,
            RESTRequest request,
            Class<? extends RESTResponse> response) {
        assertThatThrownBy(() -> client.post(path, request, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("RESTApi");
        assertThatThrownBy(() -> client.post(path, request, response, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("RESTApi");
    }

    @Test
    void testGenericGetOnlyDecodesTheResponse() {
        RESTClient transport = new HttpClient(options.get(URI));
        for (int status : Arrays.asList(200, 202)) {
            String body = status == 200 ? LOGICAL.replace("sales db", "other") : LOGICAL;
            String database = status == 200 ? "other" : "sales db";
            reply(status, body);
            reply(status, body);
            reply(status, body);
            GetResourceResponse direct = transport.get(PATH, GetResourceResponse.class, null);
            GetResourceResponse queried =
                    transport.get(PATH, Collections.emptyMap(), GetResourceResponse.class, null);
            assertThat(direct.getResource().identifier().getDatabaseName()).isEqualTo(database);
            assertThat(queried.getResource()).isEqualTo(direct.getResource());
            assertThrows(RESTException.class, () -> api.getResource(ID));
        }
        assertThat(requests)
                .hasSize(6)
                .allSatisfy(r -> assertThat(r.target).isEqualTo("GET " + PATH));
    }

    @Test
    void testOnly200WithAValueSucceeds() {
        for (int status : Arrays.asList(201, 202, 204, 206)) {
            reply(status, status == 204 ? null : LOGICAL);
            assertThat(assertThrows(RESTException.class, () -> api.getResource(ID)))
                    .hasMessageNotContaining(UNKNOWN);
            reply(status, status == 204 ? null : SNAPSHOT);
            assertThrows(RESTException.class, () -> api.getResourceVersion(ID, 0));
            reply(status, status == 204 ? null : SNAPSHOT);
            assertThrows(RESTException.class, () -> api.getLatestResourceVersion(ID));
            reply(status, status == 204 ? null : LOGICAL);
            assertUnknownWrite(RESOURCES, () -> api.createResource(RESOURCE));
            reply(status, status == 204 ? null : SNAPSHOT);
            assertUnknownWrite(VERSIONS, () -> api.createResourceVersion(ID, FILE));
        }
        for (String body : Arrays.asList(null, "", "null", " ", "{}")) {
            assertInvalidLookup(body, () -> api.getResourceVersion(ID, 0));
        }
        assertThat(requests).hasSize(25);
    }

    @Test
    void testMissingAndConflictingResources() throws JsonProcessingException {
        for (String type :
                Arrays.asList(
                        ErrorResponse.RESOURCE_TYPE_DATABASE,
                        ErrorResponse.RESOURCE_TYPE_RESOURCE,
                        ErrorResponse.RESOURCE_TYPE_RESOURCE_VERSION)) {
            reply(
                    404,
                    "{\"code\":404,\"resourceType\":\"" + type + "\",\"resourceName\":\"item\"}");
            NoSuchResourceException missing =
                    assertThrows(
                            NoSuchResourceException.class, () -> api.getResourceVersion(ID, 0));
            assertThat(missing.resourceType()).isEqualTo(type);
            assertThat(missing.resourceName()).isEqualTo("item");
            assertThat(missing).hasMessageContaining("resource-test");
        }
        for (String type :
                Arrays.asList(
                        ErrorResponse.RESOURCE_TYPE_RESOURCE, ErrorResponse.RESOURCE_TYPE_TABLE)) {
            reply(409, "{\"resourceType\":\"" + type + "\",\"resourceName\":\"item\"}");
            AlreadyExistsException conflict =
                    assertThrows(AlreadyExistsException.class, () -> api.createResource(RESOURCE));
            assertThat(conflict.resourceType()).isEqualTo(type);
            assertThat(conflict.resourceName()).isEqualTo("item");
        }

        reply(409, toJson(new ErrorResponse("RESOURCE", "item", "private detail", (Integer) null)));
        AlreadyExistsException conflict =
                assertThrows(AlreadyExistsException.class, () -> api.createResource(RESOURCE));
        assertThat(conflict.resourceType()).isEqualTo("RESOURCE");
        assertThat(conflict.resourceName()).isEqualTo("item");
        assertThat(conflict)
                .hasMessageContaining("requestId:resource-test")
                .hasMessageNotContaining(UNKNOWN)
                .hasMessageNotContaining("private detail");
    }

    @Test
    void testHttpStatusTakesPrecedence() {
        reply(
                503,
                "{\"code\":404,\"resourceType\":\"RESOURCE_VERSION\",\"message\":\"not found\"}");
        assertThatThrownBy(() -> api.createResourceVersion(ID, FILE))
                .isInstanceOf(ServiceUnavailableException.class)
                .hasMessageContaining("503")
                .hasMessageContaining(UNKNOWN)
                .hasMessageContaining("resource-test");
        for (String body :
                Arrays.asList(
                        null,
                        "",
                        "null",
                        "bad body",
                        "{}",
                        "{\"resourceType\":123,\"resourceName\":\"item\"}",
                        "{\"resourceType\":\"RESOURCE\",\"resourceName\":123}",
                        "{\"code\":409,\"resourceType\":\"RESOURCE\"}",
                        "{\"code\":\"404\",\"resourceType\":\"RESOURCE\"}",
                        "{\"code\":404.0,\"resourceType\":\"RESOURCE\"}")) {
            reply(404, body);
            NoSuchResourceException missing =
                    assertThrows(
                            NoSuchResourceException.class, () -> api.getLatestResourceVersion(ID));
            assertThat(missing.resourceType()).isEmpty();
            assertThat(missing.resourceName()).isEmpty();
            assertThat(missing)
                    .hasMessageContaining("resource-test")
                    .hasMessageNotContaining("bad body");
        }
        for (String body :
                Arrays.asList(
                        null,
                        "{\"code\":404,\"resourceType\":\"RESOURCE\"}",
                        "{\"code\":\"409\",\"resourceType\":\"RESOURCE\"}",
                        "{\"code\":409.0,\"resourceType\":\"RESOURCE\"}",
                        "{\"resourceType\":false,\"resourceName\":\"item\"}")) {
            reply(409, body);
            AlreadyExistsException conflict =
                    assertThrows(AlreadyExistsException.class, () -> api.createResource(RESOURCE));
            assertThat(conflict.resourceType()).isEmpty();
            assertThat(conflict.resourceName()).isEmpty();
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"RESOURCE", "RESOURCE_VERSION"})
    void testErrorResponseWithExplicitNullCode(String type) throws Exception {
        String json = toJson(new ErrorResponse(type, "item", "private detail", (Integer) null));
        assertThat(json).contains("\"code\":null");
        reply(404, json);
        NoSuchResourceException missing =
                assertThrows(NoSuchResourceException.class, () -> api.getLatestResourceVersion(ID));
        assertThat(missing.resourceType()).isEqualTo(type);
        assertThat(missing.resourceName()).isEqualTo("item");
        assertThat(missing)
                .hasMessageContaining("requestId:resource-test")
                .hasMessageNotContaining("private detail");
    }

    @Test
    void testUtf8ResponseBytes() throws Exception {
        String template = SNAPSHOT.replace(FILE.uri(), "s3://bucket/a@b.jar");
        byte[] damaged = invalidUtf8(template);
        String canonical = "s3://bucket/a%EF%BF%BDb.jar";
        ResourceFileSpec expected =
                new ResourceFileSpec(canonical, FILE.size(), FILE.lastModifiedTime());
        replyBytes(200, damaged, damaged.length);
        assertReadFailure(200, RESTException.class, () -> api.getResourceVersion(ID, 0));
        replyBytes(200, damaged, damaged.length);
        assertReadFailure(200, RESTException.class, () -> api.createResourceVersion(ID, expected));
        assertTargets(0, "GET " + VERSIONS + "/0", "POST " + VERSIONS);

        replyEncoded(damaged, "UTF-8", true);
        assertReadFailure(200, RESTException.class, () -> api.getLatestResourceVersion(ID));

        for (String replacement : Arrays.asList("\uFFFD", "\\uFFFD")) {
            reply(200, template.replace("@", replacement));
            assertThat(api.getResourceVersion(ID, 0).fileSpec().uri()).isEqualTo(canonical);
        }
        reply(200, template.replace("@", "%FF"));
        assertThat(api.getLatestResourceVersion(ID).fileSpec().uri())
                .isEqualTo("s3://bucket/a%FFb.jar");
        assertThat(requests).hasSize(6);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testUnreadableBodyPreservesHeaders(boolean truncated) {
        // Even a complete, valid-looking object is not a receipt if the stream ended early.
        String error =
                "{\"resourceType\":\"RESOURCE_VERSION\",\"resourceName\":\"item\",\"message\":\"private@detail\"}";
        for (int status : Arrays.asList(404, 409, 503, 200)) {
            String json = status == 200 ? SNAPSHOT : error;
            if (!truncated) {
                json = json.replace("bucket", "buck@t");
            }
            byte[] bytes = truncated ? json.getBytes(StandardCharsets.UTF_8) : invalidUtf8(json);
            replyBytes(status, bytes, bytes.length + (truncated ? 1 : 0));
        }
        NoSuchResourceException missing =
                assertReadFailure(
                        404, NoSuchResourceException.class, () -> api.getLatestResourceVersion(ID));
        assertThat(missing.resourceType()).isEmpty();
        assertThat(missing.resourceName()).isEmpty();
        AlreadyExistsException conflict =
                assertReadFailure(
                        409, AlreadyExistsException.class, () -> api.createResource(RESOURCE));
        assertThat(conflict.resourceType()).isEmpty();
        assertThat(conflict.resourceName()).isEmpty();
        assertThat(conflict).hasMessageNotContaining(UNKNOWN);
        ServiceUnavailableException unavailable =
                assertReadFailure(
                        503,
                        ServiceUnavailableException.class,
                        () -> api.createResourceVersion(ID, FILE));
        assertThat(unavailable.getMessage()).containsOnlyOnce(UNKNOWN);
        assertThat(
                        assertReadFailure(
                                200,
                                RESTException.class,
                                () -> api.createResourceVersion(ID, FILE)))
                .hasMessageContaining(UNKNOWN);
        assertTargets(
                0,
                "GET " + VERSIONS + "/latest",
                "POST " + RESOURCES,
                "POST " + VERSIONS,
                "POST " + VERSIONS);
    }

    private static <T extends RESTException> T assertReadFailure(
            int status, Class<T> type, Executable request) {
        T error = assertThrows(type, request);
        assertThat(error)
                .isExactlyInstanceOf(type)
                .hasMessageContaining("HTTP " + status)
                .hasMessageContaining("requestId:resource-test")
                .hasMessageContaining("Failed to read")
                .hasMessageNotContaining("private")
                .hasMessageNotContaining("s3://")
                .hasNoCause();
        return error;
    }

    @Test
    void testInvalidCreationReceipts() {
        assertInvalidReceipts(
                RESOURCES,
                () -> api.createResource(RESOURCE),
                LOGICAL,
                LOGICAL.replace("jar", "py"),
                SNAPSHOT,
                "{" + METADATA + ",\"version\":0,\"uri\":null}");
    }

    @Test
    void testInvalidPublicationReceipts() {
        assertInvalidReceipts(
                VERSIONS,
                () -> api.createResourceVersion(ID, FILE),
                SNAPSHOT,
                SNAPSHOT.replace("%2520", "%20"),
                SNAPSHOT.replace("9007199254740993", "-1"),
                SNAPSHOT.replace(":-1", ":0"),
                SNAPSHOT.replace("\"version\":0", "\"version\":0,\"alias\":\"\\uDC00\""));
    }

    private void assertInvalidReceipts(
            String path, Executable write, String receipt, String... mismatches) {
        List<String> invalid =
                new ArrayList<>(Arrays.asList(null, "", "null", " ", "{}", "private invalid JSON"));
        invalid.add(receipt.replace("sales db", "other"));
        invalid.add(receipt.replace("a+b/c%2F", "other"));
        invalid.add(receipt.replace("\"jar\"", "\"jar\",\"comment\":\"\\uD800\""));
        Collections.addAll(invalid, mismatches);
        for (String body : invalid) {
            reply(200, body);
            assertUnknownWrite(path, write);
        }
        byte[] bytes = receipt.getBytes(StandardCharsets.UTF_8);
        replyBytes(200, bytes, bytes.length + 1);
        assertUnknownWrite(path, write);
        byte[] damaged = invalidUtf8(receipt.replace("sales db", "sales@db"));
        replyBytes(200, damaged, damaged.length);
        assertUnknownWrite(path, write);
    }

    private void assertUnknownWrite(String path, Executable write) {
        int start = requests.size();
        RESTException failure = assertThrows(RESTException.class, write);
        assertThat(failure)
                .isExactlyInstanceOf(RESTException.class)
                .hasMessageContaining("requestId:resource-test")
                .hasMessageNotContaining("private")
                .hasMessageNotContaining("bucket")
                .hasNoCause();
        assertThat(failure.getMessage()).containsOnlyOnce(UNKNOWN);
        assertTargets(start, "POST " + path);
    }

    @Test
    void testErrorDiagnostics() {
        assertError(400, BadRequestException.class);
        assertError(401, NotAuthorizedException.class);
        assertError(403, ForbiddenException.class);
        assertError(501, NotImplementedException.class);
        assertThat(requests).hasSize(16);
    }

    private void assertError(int status, Class<? extends RESTException> type) {
        for (String message : Arrays.asList("private detail", FILE.uri())) {
            for (ThrowingCallable call :
                    Arrays.<ThrowingCallable>asList(
                            () -> api.getLatestResourceVersion(ID),
                            () -> api.createResourceVersion(ID, FILE))) {
                reply(status, "{\"message\":\"" + message + "\"}");
                assertThatThrownBy(call)
                        .isExactlyInstanceOf(type)
                        .hasMessageContaining("HTTP " + status)
                        .hasMessageContaining("requestId:resource-test")
                        .hasMessageNotContaining(UNKNOWN)
                        .hasMessageNotContaining(message)
                        .hasNoCause();
            }
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {301, 302, 303, 307, 308})
    void testResourceLookupsRejectRedirects(int status) {
        RESTApi client = negotiate(200, "{\"overrides\":{\"prefix\":\"p\"}}");
        String path = PATH.replace("cat%2Fid", "p");
        assertAll(
                () -> assertNoRedirect(status, path, LOGICAL, () -> client.getResource(ID)),
                () ->
                        assertNoRedirect(
                                status,
                                path + "/versions/0",
                                SNAPSHOT,
                                () -> client.getResourceVersion(ID, 0)),
                () ->
                        assertNoRedirect(
                                status,
                                path + "/versions/latest",
                                SNAPSHOT,
                                () -> client.getLatestResourceVersion(ID)));
    }

    private void assertNoRedirect(int status, String path, String body, ThrowingCallable lookup) {
        int start = requests.size();
        String location = path.replace("/v1/p/", "/v1/q/");
        redirect(status, location);
        // A different catalog can have the same identifier and version number.
        reply(200, body);
        Throwable failure = catchThrowable(lookup);
        assertTargets(start, "GET " + path);
        assertThat(replies).hasSize(1);
        replies.clear();
        assertThat(failure)
                .isExactlyInstanceOf(RESTException.class)
                .hasMessageContaining("HTTP " + status)
                .hasMessageContaining("requestId:source-p")
                .hasMessageNotContaining(location)
                .hasMessageNotContaining(UNKNOWN)
                .hasNoCause();
    }

    @Test
    void testExistingModelRequestWithSameNamedMethod() throws JsonProcessingException {
        ProviderModelDefinition definition =
                new ProviderModelDefinition(
                        "provider",
                        "model",
                        Collections.singletonList(new ModelField("input", "STRING", null)),
                        null,
                        Collections.emptyMap());
        CreateModelRequest request =
                new CreateModelRequest("m", null, definition) {
                    // An existing caller's method must not opt its POST into receipt validation.
                    public boolean requiresResponseValidation() {
                        return true;
                    }
                };
        reply(200, toJson(request));
        assertThat(api.createModel(Identifier.create("db", "m"), request).getName()).isEqualTo("m");
        assertTargets(0, "POST /v1/cat%2Fid/databases/db/models");
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testVersionLookupsRejectRedirectsAfterRetry(boolean latest) {
        String path = VERSIONS + (latest ? "/latest" : "/0");
        String location = path.replace("cat%2Fid", "other");
        reply(429, null);
        redirect(307, location);
        reply(200, SNAPSHOT);
        ThrowingCallable lookup =
                latest
                        ? () -> api.getLatestResourceVersion(ID)
                        : () -> api.getResourceVersion(ID, 0);
        assertThatThrownBy(lookup)
                .isExactlyInstanceOf(RESTException.class)
                .hasMessageContaining("HTTP 307")
                .hasMessageContaining("requestId:source-p")
                .hasMessageNotContaining(location)
                .hasMessageNotContaining(UNKNOWN);
        assertTargets(0, "GET " + path, "GET " + path);
        assertThat(replies).hasSize(1);
    }

    @Test
    void testConfigAndDatabaseGetStillFollowRedirects() {
        redirect(302, "/config-target");
        reply(200, "{\"overrides\":{\"prefix\":\"p\"}}");
        RESTApi client = new RESTApi(options);
        redirect(302, "/v1/q/databases/db");
        reply(200, "{\"name\":\"db-q\"}");
        assertThat(client.getDatabase("db").getName()).isEqualTo("db-q");
        assertTargets(
                0,
                "GET /v1/config",
                "GET /config-target",
                "GET /v1/p/databases/db",
                "GET /v1/q/databases/db");
    }

    private void redirect(int status, String location) {
        replies.add(
                exchange -> {
                    exchange.getResponseHeaders().set("Location", location);
                    exchange.getResponseHeaders().set("x-request-id", "source-p");
                    exchange.sendResponseHeaders(status, -1);
                });
    }

    @ParameterizedTest
    @ValueSource(ints = {429, 500, 502, 503, 504, 301, 302, 303, 307, 308, 401, 407, 0})
    void testNoReplayAfterServerReceivesWrite(int status) {
        assertAll(
                () ->
                        assertSingleWrite(
                                status, RESOURCES, () -> api.createResource(RESOURCE), LOGICAL),
                () ->
                        assertSingleWrite(
                                status,
                                VERSIONS,
                                () -> api.createResourceVersion(ID, FILE),
                                SNAPSHOT));
    }

    private void assertSingleWrite(
            int status, String path, ThrowingCallable write, String success) {
        requests.clear();
        replies.add(
                exchange -> {
                    if (status == 0) {
                        // The request was recorded. Drop the connection before sending any headers.
                        return;
                    }
                    if (status == 429 || status == 503) {
                        exchange.getResponseHeaders().set("Retry-After", "1");
                    } else if (status >= 300 && status < 400) {
                        exchange.getResponseHeaders().set("Location", "/redirect-target");
                    } else if (status == 401 || status == 407) {
                        exchange.getResponseHeaders()
                                .set(
                                        status == 401 ? "WWW-Authenticate" : "Proxy-Authenticate",
                                        "Basic realm=\"catalog\"");
                    }
                    String body =
                            status == 500
                                    ? toJson(new ErrorResponse(null, null, FILE.uri(), status))
                                    : null;
                    respond(exchange, status, body);
                });
        // Any retry or redirect (including a GET) would receive a valid success response.
        reply(200, success);
        RESTException failure = assertThrows(RESTException.class, write::call);
        assertTargets(0, "POST " + path);
        assertThat(requests.get(0).body).isNotEmpty();
        assertThat(replies).hasSize(1);
        replies.clear();
        assertThat(failure).hasMessageNotContaining("redirect-target");
        if (status == 0) {
            assertThat(failure)
                    .isExactlyInstanceOf(RESTException.class)
                    .hasNoCause()
                    .hasMessageNotContaining(path)
                    .hasMessageNotContaining("bucket")
                    .hasMessageNotContaining("requestId:")
                    .hasMessageNotContaining("HTTP ");
            assertThat(failure.getMessage()).containsOnlyOnce(UNKNOWN);
        } else if (Arrays.asList(429, 500, 502, 503, 504).contains(status)) {
            assertThat(failure.getMessage())
                    .contains("HTTP " + status, "requestId:resource-test")
                    .containsOnlyOnce(UNKNOWN);
            if (status == 500) {
                assertThat(failure)
                        .isExactlyInstanceOf(ServiceFailureException.class)
                        .hasMessageNotContaining("bucket")
                        .hasNoCause();
            }
        } else {
            assertThat(failure).hasMessageNotContaining(UNKNOWN);
        }
    }

    @Test
    void testOtherOperationsKeepRetryAndRedirectBehavior() {
        reply(503, null);
        reply(200, LOGICAL);
        assertThat(api.getResource(ID)).isEqualTo(RESOURCE);

        reply(503, null);
        reply(200, null);
        api.createDatabase("db", Collections.emptyMap());

        replies.add(
                exchange -> {
                    exchange.getResponseHeaders().set("Location", "/redirect-target");
                    respond(exchange, 307, null);
                });
        reply(202, null);
        PolicyRequest policy = new PolicyRequest(null, null, "user");
        assertThat(policy.isRetrySafe()).isFalse();
        new HttpClient(options.get(URI)).post("/policy", policy, null);

        reply(202, "{\"name\":\"db\"}");
        assertThat(api.getDatabase("db").getName()).isEqualTo("db");
        assertTargets(
                0,
                "GET " + PATH,
                "GET " + PATH,
                "POST /v1/cat%2Fid/databases",
                "POST /v1/cat%2Fid/databases",
                "POST /policy",
                "POST /redirect-target",
                "GET /v1/cat%2Fid/databases/db");
    }

    private void assertRequest(int index, String target, String action, @Nullable String json)
            throws IOException {
        Request request = requests.get(index);
        assertThat(request.target).isEqualTo(target);
        assertThat(request.action).isEqualTo(action);
        if (json == null) {
            assertThat(request.body).isEmpty();
        } else {
            assertThat(request.contentType).startsWith("application/json");
            assertThat(request.signedDigest).isEqualTo(request.digest);
            assertThat(OBJECT_MAPPER.readTree(request.body))
                    .isEqualTo(OBJECT_MAPPER.readTree(json));
        }
    }

    private void reply(int status, @Nullable String body) {
        replies.add(exchange -> respond(exchange, status, body));
    }

    private static byte[] invalidUtf8(String json) {
        byte[] bytes = json.getBytes(StandardCharsets.US_ASCII);
        bytes[json.indexOf('@')] = (byte) 0xFF;
        return bytes;
    }

    private void replyBytes(int status, byte[] bytes, int declaredLength) {
        replies.add(exchange -> respondBytes(exchange, status, bytes, declaredLength, "UTF-8"));
    }

    private void replyEncoded(byte[] bytes, String charset, boolean compress) throws IOException {
        if (!compress) {
            replies.add(exchange -> respondBytes(exchange, 200, bytes, bytes.length, charset));
            return;
        }
        ByteArrayOutputStream compressed = new ByteArrayOutputStream();
        try (GZIPOutputStream gzip = new GZIPOutputStream(compressed)) {
            gzip.write(bytes);
        }
        replies.add(
                exchange -> {
                    exchange.getResponseHeaders().set("Content-Encoding", "gzip");
                    respondBytes(
                            exchange, 200, compressed.toByteArray(), compressed.size(), charset);
                });
    }

    private void replyWithConflictingCharset(String json) {
        byte[] bytes = json.getBytes(StandardCharsets.UTF_8);
        replies.add(exchange -> respondBytes(exchange, 200, bytes, bytes.length, "ISO-8859-1"));
    }

    private static void respondBytes(
            HttpExchange exchange, int status, byte[] bytes, int declaredLength, String charset)
            throws IOException {
        exchange.getResponseHeaders().set("x-request-id", "resource-test");
        exchange.getResponseHeaders().set("Content-Type", "application/json; charset=" + charset);
        if (declaredLength > bytes.length) {
            exchange.getResponseHeaders().set("Connection", "close");
        }
        exchange.sendResponseHeaders(status, declaredLength);
        exchange.getResponseBody().write(bytes);
        exchange.getResponseBody().flush();
    }

    private static void respond(HttpExchange exchange, int status, @Nullable String body)
            throws IOException {
        if (body == null) {
            exchange.getResponseHeaders().set("x-request-id", "resource-test");
            exchange.sendResponseHeaders(status, -1);
        } else {
            byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
            respondBytes(exchange, status, bytes, bytes.length, "UTF-8");
        }
    }

    private static class Request {
        private final String target;
        private final String action;
        private final String body;
        private final String contentType;
        private final String digest;
        private final String signedDigest;

        private Request(HttpExchange exchange) throws IOException {
            target = exchange.getRequestMethod() + " " + exchange.getRequestURI().toASCIIString();
            action = exchange.getRequestHeaders().getFirst("x-acs-action");
            byte[] bytes = ByteStreams.toByteArray(exchange.getRequestBody());
            body = new String(bytes, StandardCharsets.UTF_8);
            digest = Hashing.sha256().hashBytes(bytes).toString();
            signedDigest = exchange.getRequestHeaders().getFirst("x-acs-content-sha256");
            contentType = exchange.getRequestHeaders().getFirst("Content-Type");
        }
    }
}
