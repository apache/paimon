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

import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.options.Options;
import org.apache.paimon.resource.Resource;
import org.apache.paimon.resource.ResourceChange;
import org.apache.paimon.resource.ResourceFileNotAvailableException;
import org.apache.paimon.resource.ResourceFileSpec;
import org.apache.paimon.resource.ResourceType;
import org.apache.paimon.resource.ResourceVersion;
import org.apache.paimon.rest.exceptions.RESTException;

import okhttp3.mockwebserver.Dispatcher;
import okhttp3.mockwebserver.MockResponse;
import okhttp3.mockwebserver.MockWebServer;
import okhttp3.mockwebserver.QueueDispatcher;
import okhttp3.mockwebserver.RecordedRequest;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.AtomicReferenceArray;

import static java.util.Collections.singletonList;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests validation and retry behavior for resource writes. */
class ResourceRequestRetryTest {

    private static final Identifier IDENTIFIER = Identifier.create("demo", "weights.bin");
    private static final String VERSIONS_PATH =
            "/v1/test/databases/demo/resources/weights.bin/versions";

    private MockWebServer server;
    private RESTCatalog catalog;
    private Resource file;

    @Test
    void legacyAlterMapsBadRequestAndKeepsCause() {
        server.enqueue(failure(400));
        assertThatThrownBy(
                        () ->
                                catalog.alterResource(
                                        IDENTIFIER,
                                        singletonList(ResourceChange.updateUri("/new")),
                                        false))
                .isInstanceOf(IllegalArgumentException.class)
                .hasCauseInstanceOf(RESTException.class);
    }

    @ParameterizedTest
    @ValueSource(strings = {"read", "alter"})
    void missingReadableFileKeepsRestCause(String operation) {
        server.enqueue(
                new MockResponse()
                        .setResponseCode(404)
                        .setBody(
                                "{\"code\":404,\"resourceType\":\"RESOURCE_FILE\",\"resourceName\":\"weights.bin\",\"message\":\"No readable file\"}"));
        assertThatThrownBy(
                        () -> {
                            if ("read".equals(operation)) {
                                catalog.getResource(IDENTIFIER);
                            } else {
                                catalog.alterResource(
                                        IDENTIFIER,
                                        singletonList(ResourceChange.updateUri("/new")),
                                        false);
                            }
                        })
                .isInstanceOf(ResourceFileNotAvailableException.class)
                .hasCauseInstanceOf(RESTException.class);
    }

    @Test
    void missingCreationArgumentsAreRejectedBeforeLogicalCreation() {
        assertThatThrownBy(() -> catalog.createResource(null, ResourceType.FILE, null, false))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Resource identifier must not be null.");
        assertThatThrownBy(() -> catalog.createResource(IDENTIFIER, null, null, false))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Resource type must not be null.");
        assertThat(server.getRequestCount()).isZero();
    }

    @ParameterizedTest
    @ValueSource(strings = {"number", "alias", "delete-version", "delete-alias"})
    void versionOperationsMapBadRequestAndPreserveCause(String operation) {
        server.enqueue(failure(400));
        assertThatThrownBy(
                        () -> {
                            switch (operation) {
                                case "number":
                                    catalog.getResourceVersion(IDENTIFIER, 0);
                                    break;
                                case "alias":
                                    catalog.getResourceVersionByAlias(IDENTIFIER, "stable");
                                    break;
                                case "delete-version":
                                    catalog.deleteResourceVersion(IDENTIFIER, 0);
                                    break;
                                case "delete-alias":
                                    catalog.deleteResourceVersionAlias(IDENTIFIER, "stable");
                                    break;
                                default:
                                    throw new AssertionError(operation);
                            }
                        })
                .isInstanceOf(IllegalArgumentException.class)
                .hasCauseInstanceOf(RESTException.class);
        assertThat(server.getRequestCount()).isEqualTo(1);
    }

    @Test
    void fileSpecCreationOmitsVersionNumber() throws Exception {
        server.enqueue(new MockResponse());
        catalog.createResourceVersion(
                IDENTIFIER, new ResourceFileSpec("/uploaded", 12, -1), "stable");
        String first = server.takeRequest().getBody().readUtf8();
        assertThat(first)
                .contains("\"alias\":\"stable\"", "\"size\":12")
                .doesNotContain("\"version\"", "identifier", "resourceType", "comment");
    }

    @Test
    void firstVersionRegistrationOmitsVersionNumber() throws Exception {
        server.enqueue(new MockResponse());
        server.enqueue(new MockResponse());
        catalog.createResource(IDENTIFIER, file.resourceType(), file.comment().orElse(null), false);
        assertThat(server.getRequestCount()).isEqualTo(1);
        assertThat(server.takeRequest().getBody().readUtf8())
                .doesNotContain("\"uri\"", "\"version\"");
        catalog.createResourceVersion(
                IDENTIFIER,
                new ResourceFileSpec(file.uri(), file.size(), file.lastModifiedTime()),
                "stable");
        assertThat(server.takeRequest().getBody().readUtf8())
                .contains("\"alias\":\"stable\"", "\"size\":100")
                .doesNotContain("\"version\"");
    }

    @Test
    void aliasSelectorsRejectNullBeforeSendingRequests() {
        assertThatThrownBy(() -> catalog.getResourceVersionByAlias(IDENTIFIER, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("alias must not be null");
        assertThatThrownBy(() -> catalog.deleteResourceVersionAlias(IDENTIFIER, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("alias must not be null");
        assertThatThrownBy(() -> catalog.setResourceVersionAlias(IDENTIFIER, 0, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("alias must not be null");
        assertThat(server.getRequestCount()).isZero();
    }

    @Test
    void versionPaginationMapsBadRequestAndPreservesCause() {
        server.enqueue(failure(400));
        assertThatThrownBy(() -> catalog.listResourceVersionsPaged(IDENTIFIER, 1, "bad"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasCauseInstanceOf(RESTException.class);
    }

    @ParameterizedTest
    @CsvSource({
        "307,create",
        "303,create",
        "307,initial",
        "303,initial",
        "307,version",
        "303,version",
        "307,file",
        "303,file",
        "307,alias",
        "303,alias",
        "307,delete",
        "303,delete",
        "307,uri",
        "303,uri"
    })
    void resourceWritesDoNotFollowRedirects(int status, String operation) {
        server.setDispatcher(
                new Dispatcher() {
                    @Override
                    public MockResponse dispatch(RecordedRequest request) {
                        if ("initial".equals(operation)
                                && request.getPath().endsWith("/resources")) {
                            return new MockResponse();
                        }
                        return new MockResponse()
                                .setResponseCode(status)
                                .addHeader("Location", server.url("/redirected"))
                                .setBody("{}");
                    }
                });
        assertThatThrownBy(
                        () -> {
                            switch (operation) {
                                case "create":
                                    catalog.createResource(
                                            IDENTIFIER,
                                            file.resourceType(),
                                            file.comment().orElse(null),
                                            false);
                                    break;
                                case "initial":
                                    catalog.createResource(
                                            IDENTIFIER,
                                            file.resourceType(),
                                            file.comment().orElse(null),
                                            false);
                                    catalog.createResourceVersion(
                                            IDENTIFIER,
                                            new ResourceFileSpec(
                                                    file.uri(),
                                                    file.size(),
                                                    file.lastModifiedTime()),
                                            null);
                                    break;
                                case "version":
                                    catalog.createResourceVersion(
                                            IDENTIFIER,
                                            new ResourceFileSpec(
                                                    file.uri(),
                                                    file.size(),
                                                    file.lastModifiedTime()),
                                            null);
                                    break;
                                case "file":
                                    catalog.updateResourceVersion(
                                            IDENTIFIER, 0, new ResourceFileSpec("/new", 1, 1));
                                    break;
                                case "alias":
                                    catalog.setResourceVersionAlias(IDENTIFIER, 0, "release-a");
                                    break;
                                case "delete":
                                    catalog.deleteResourceVersion(IDENTIFIER, 0);
                                    break;
                                case "uri":
                                    catalog.alterResource(
                                            IDENTIFIER,
                                            singletonList(ResourceChange.updateUri("/new")),
                                            false);
                                    break;
                                default:
                                    throw new AssertionError(operation);
                            }
                        })
                .isInstanceOf(RuntimeException.class);
        assertThat(server.getRequestCount()).isEqualTo("initial".equals(operation) ? 2 : 1);
    }

    @BeforeEach
    void setUp() throws Exception {
        server = new MockWebServer();
        server.start();
        Options options = new Options();
        options.set("uri", server.url("/").toString());
        options.set("prefix", "test");
        options.set("token.provider", "bear");
        options.set("token", "test-token");
        options.set("data-token.enabled", "false");
        catalog = new RESTCatalog(CatalogContext.create(options), false);
        file =
                Resource.toResource(
                        ResourceType.FILE,
                        IDENTIFIER,
                        "weights",
                        "file:///weights.bin",
                        100L,
                        10L,
                        null);
    }

    @AfterEach
    void tearDown() throws Exception {
        catalog.close();
        server.shutdown();
    }

    @ParameterizedTest
    @CsvSource({"429,", "429,release-a", "503,", "503,release-a"})
    void versionCreationIsNotRetriedAfterCommit(int status, String alias) throws Exception {
        AtomicInteger versions = failAfterVersionCommit(status, alias);

        assertThatThrownBy(
                        () ->
                                catalog.createResourceVersion(
                                        IDENTIFIER,
                                        new ResourceFileSpec(
                                                file.uri(), file.size(), file.lastModifiedTime()),
                                        alias))
                .isInstanceOf(RESTException.class)
                .hasMessageContaining("Failure after commit");
        assertThat(versions.get()).isEqualTo(1);
        assertThat(server.getRequestCount()).isEqualTo(1);
        assertThat(server.takeRequest().getPath()).isEqualTo(VERSIONS_PATH);

        // Disabling retries for a creation request must not affect subsequent reads.
        server.setDispatcher(new QueueDispatcher());
        server.enqueue(failure(status));
        server.enqueue(new MockResponse().setBody("{\"resources\":[]}"));
        assertThat(catalog.listResources("demo")).isEmpty();
        assertThat(server.getRequestCount()).isEqualTo(3);
    }

    @ParameterizedTest
    @CsvSource({"429,false", "429,true", "503,false", "503,true"})
    void logicalCreationIsNotRetriedAfterCommit(int status, boolean ignoreIfExists) {
        AtomicBoolean created = new AtomicBoolean();
        server.setDispatcher(
                new Dispatcher() {
                    @Override
                    public MockResponse dispatch(RecordedRequest request) {
                        return created.compareAndSet(false, true) ? failure(status) : failure(409);
                    }
                });

        assertThatThrownBy(
                        () ->
                                catalog.createResource(
                                        IDENTIFIER,
                                        file.resourceType(),
                                        file.comment().orElse(null),
                                        ignoreIfExists))
                .isInstanceOf(RESTException.class)
                .hasMessageContaining("Failure after commit");
        assertThat(created.get()).isTrue();
        assertThat(server.getRequestCount()).isEqualTo(1);
    }

    @ParameterizedTest
    @CsvSource({"429,", "429,release-a", "503,", "503,release-a"})
    void explicitFirstVersionCreationIsNotRetriedAfterCommit(int status, String alias)
            throws Exception {
        AtomicInteger versions = failAfterVersionCommit(status, alias);
        catalog.createResource(IDENTIFIER, file.resourceType(), file.comment().orElse(null), false);

        assertThatThrownBy(
                        () ->
                                catalog.createResourceVersion(
                                        IDENTIFIER,
                                        new ResourceFileSpec(
                                                file.uri(), file.size(), file.lastModifiedTime()),
                                        alias))
                .isInstanceOf(RESTException.class)
                .hasMessageContaining("Failure after commit");
        assertThat(versions.get()).isEqualTo(1);
        assertThat(server.getRequestCount()).isEqualTo(2);
    }

    @ParameterizedTest
    @ValueSource(ints = {429, 503})
    void otherPostsKeepTheirRetryBehavior(int status) throws Exception {
        server.enqueue(failure(status));
        server.enqueue(new MockResponse());

        catalog.createDatabase("retry_db", false);

        assertThat(server.getRequestCount()).isEqualTo(2);
    }

    @ParameterizedTest
    @CsvSource({"429,file", "503,file", "429,alias", "503,alias"})
    void versionWritesAreNotReplayedOverLaterUpdates(int status, String target) {
        AtomicInteger writes = new AtomicInteger();
        AtomicReference<String> current = new AtomicReference<>("initial");
        server.setDispatcher(
                new Dispatcher() {
                    @Override
                    public MockResponse dispatch(RecordedRequest request) {
                        current.set("replacement");
                        if (writes.incrementAndGet() == 1) {
                            // A later write commits before the failed response reaches the client.
                            current.set("later-update");
                            return failure(status);
                        }
                        return new MockResponse();
                    }
                });

        assertThatThrownBy(
                        () -> {
                            if ("file".equals(target)) {
                                catalog.updateResourceVersion(
                                        IDENTIFIER,
                                        0,
                                        new ResourceFileSpec("/replacement.bin", 1, 0));
                            } else {
                                catalog.setResourceVersionAlias(IDENTIFIER, 0, "release-a");
                            }
                        })
                .isInstanceOf(RESTException.class)
                .hasMessageContaining("Failure after commit");
        assertThat(writes.get()).isEqualTo(1);
        assertThat(current.get()).isEqualTo("later-update");
    }

    @ParameterizedTest
    @CsvSource({"RESOURCE,true", "TABLE,true", ",true", "RESOURCE,false", "TABLE,false"})
    void ignoreIfExistsOnlyIgnoresResourceConflicts(String type, boolean ignoreIfExists)
            throws Exception {
        server.enqueue(
                new MockResponse()
                        .setResponseCode(409)
                        .setBody(
                                "{\"code\":409,\"message\":\"Name conflict\",\"resourceType\":"
                                        + (type == null ? "null" : "\"" + type + "\"")
                                        + ",\"resourceName\":\"weights.bin\"}"));

        if (ignoreIfExists && "RESOURCE".equals(type)) {
            catalog.createResource(
                    IDENTIFIER, file.resourceType(), file.comment().orElse(null), ignoreIfExists);
        } else {
            assertThatThrownBy(
                            () ->
                                    catalog.createResource(
                                            IDENTIFIER,
                                            file.resourceType(),
                                            file.comment().orElse(null),
                                            ignoreIfExists))
                    .isInstanceOf(
                            org.apache.paimon.catalog.Catalog.ResourceAlreadyExistException.class)
                    .satisfies(
                            error -> {
                                assertThat(error.getCause())
                                        .isInstanceOf(
                                                org.apache.paimon.rest.exceptions
                                                        .AlreadyExistsException.class);
                                if (!"RESOURCE".equals(type)) {
                                    assertThat(error.getMessage())
                                            .contains("Cannot create Resource", "Name conflict");
                                    if (type != null) {
                                        assertThat(error.getMessage()).contains(type);
                                    }
                                }
                            });
        }
        assertThat(server.getRequestCount()).isEqualTo(1);
    }

    @ParameterizedTest
    @ValueSource(ints = {429, 503})
    void latestUriUpdateIsNotRetriedAfterNewVersionIsCreated(int status) {
        AtomicInteger latestVersion = new AtomicInteger(0);
        AtomicReferenceArray<String> uris =
                new AtomicReferenceArray<>(new String[] {"/version-0.bin", "/version-1.bin"});
        server.setDispatcher(
                new Dispatcher() {
                    @Override
                    public MockResponse dispatch(RecordedRequest request) {
                        uris.set(latestVersion.get(), "/replacement.bin");
                        if (latestVersion.compareAndSet(0, 1)) {
                            // Another publication makes version 1 latest after version 0 was
                            // updated.
                            return failure(status);
                        }
                        return new MockResponse();
                    }
                });

        assertThatThrownBy(
                        () ->
                                catalog.alterResource(
                                        IDENTIFIER,
                                        singletonList(ResourceChange.updateUri("/replacement.bin")),
                                        false))
                .isInstanceOf(RESTException.class)
                .hasMessageContaining("Failure after commit");
        assertThat(server.getRequestCount()).isEqualTo(1);
        assertThat(latestVersion.get()).isEqualTo(1);
        assertThat(uris.get(0)).isEqualTo("/replacement.bin");
        assertThat(uris.get(1)).isEqualTo("/version-1.bin");
    }

    @Test
    void nullFileSpecIsRejectedBeforeVersionWrites() {
        assertThatThrownBy(() -> catalog.createResourceVersion(IDENTIFIER, null, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Resource file metadata must not be null.");
        assertThatThrownBy(() -> catalog.updateResourceVersion(IDENTIFIER, 0, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Resource file metadata must not be null.");
        assertThatThrownBy(() -> catalog.api().createResourceVersion(IDENTIFIER, null, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Resource file metadata must not be null.");
        assertThatThrownBy(() -> catalog.api().updateResourceVersion(IDENTIFIER, 0, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Resource file metadata must not be null.");
        assertThat(server.getRequestCount()).isZero();
    }

    @ParameterizedTest
    @CsvSource({"JAR,library.bin", "JAR,library.JAR", "PY,library.bin", "PY,library.PY"})
    void resourceTypeSuffixIsValidatedBeforeCreating(ResourceType type, String name) {
        Identifier identifier = Identifier.create("demo", name);
        server.enqueue(new MockResponse());
        server.enqueue(new MockResponse());

        assertThatThrownBy(() -> catalog.createResource(identifier, type, null, false))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(type.name() + " resource name must end with");
        assertThat(server.getRequestCount()).isZero();
    }

    @ParameterizedTest
    @CsvSource({"JAR,library.jar", "PY,library.py"})
    void validTypedResourcesCreateLogicalMetadataOnly(ResourceType type, String name)
            throws Exception {
        Identifier identifier = Identifier.create("demo", name);
        server.enqueue(new MockResponse());

        catalog.createResource(identifier, type, null, false);

        assertThat(server.getRequestCount()).isEqualTo(1);
    }

    @ParameterizedTest
    @CsvSource({
        "429,alias",
        "503,alias",
        "429,resource",
        "503,resource",
        "429,version",
        "503,version"
    })
    void resourceDeletionIsNotRetriedAgainstAReplacement(int status, String target) {
        AtomicInteger deletes = new AtomicInteger();
        AtomicBoolean replacementExists = new AtomicBoolean();
        server.setDispatcher(
                new Dispatcher() {
                    @Override
                    public MockResponse dispatch(RecordedRequest request) {
                        int attempt = deletes.incrementAndGet();
                        // The first delete succeeds, then the name or version is reused.
                        replacementExists.set(attempt == 1);
                        return attempt == 1 ? failure(status) : new MockResponse();
                    }
                });

        assertThatThrownBy(
                        () -> {
                            switch (target) {
                                case "alias":
                                    catalog.deleteResourceVersionAlias(IDENTIFIER, "stable");
                                    break;
                                case "resource":
                                    catalog.dropResource(IDENTIFIER, false);
                                    break;
                                default:
                                    catalog.deleteResourceVersion(IDENTIFIER, 0);
                            }
                        })
                .isInstanceOf(RESTException.class)
                .hasMessageContaining("Failure after commit");
        assertThat(deletes.get()).isEqualTo(1);
        assertThat(replacementExists.get()).isTrue();
    }

    @ParameterizedTest
    @ValueSource(ints = {429, 503})
    void otherDeletesKeepTheirRetryBehavior(int status) {
        server.enqueue(failure(status));
        server.enqueue(new MockResponse());
        catalog.api().dropFunction(IDENTIFIER);
        assertThat(server.getRequestCount()).isEqualTo(2);
    }

    @ParameterizedTest
    @ValueSource(strings = {".", ".."})
    void reservedAliasesAreRejectedBeforeAnyWrite(String alias) {
        assertThatThrownBy(
                        () ->
                                catalog.createResourceVersion(
                                        IDENTIFIER,
                                        new ResourceFileSpec(
                                                file.uri(), file.size(), file.lastModifiedTime()),
                                        alias))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> catalog.setResourceVersionAlias(IDENTIFIER, 0, alias))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(server.getRequestCount()).isZero();
    }

    @Test
    void rejectsMismatchedVersionAndAliasResponses() {
        String versionTwo =
                "{\"name\":\"weights.bin\",\"resourceType\":\"file\",\"version\":2,"
                        + "\"alias\":\"other\",\"uri\":\"file:///weights.bin\","
                        + "\"size\":1,\"lastModifiedTime\":1}";
        server.enqueue(new MockResponse().setBody(versionTwo));
        assertThatThrownBy(() -> catalog.getResourceVersion(IDENTIFIER, 0))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("version 2");
        server.enqueue(new MockResponse().setBody(versionTwo));
        assertThatThrownBy(
                        () ->
                                catalog.updateResourceVersion(
                                        IDENTIFIER, 0, new ResourceFileSpec("/new", 1L, 1L)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("version 2");
        server.enqueue(new MockResponse().setBody(versionTwo));
        assertThatThrownBy(() -> catalog.getResourceVersionByAlias(IDENTIFIER, "stable"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("alias 'other'");
    }

    @Test
    void restApiCreateResourceValidatesNameAndSuffix() {
        assertThatThrownBy(
                        () ->
                                catalog.api()
                                        .createResource(
                                                Identifier.create("demo", "a/b"),
                                                null,
                                                ResourceType.FILE))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(
                        () ->
                                catalog.api()
                                        .createResource(
                                                Identifier.create("demo", "library.bin"),
                                                null,
                                                ResourceType.JAR))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(server.getRequestCount()).isZero();
    }

    @ParameterizedTest
    @ValueSource(strings = {"", " "})
    void conflictWithBlankResourceTypeDoesNotEmitDoubleColon(String resourceType) {
        server.enqueue(
                new MockResponse()
                        .setResponseCode(409)
                        .setBody(
                                "{\"code\":409,\"resourceType\":\""
                                        + resourceType
                                        + "\",\"message\":\"Name conflict\"}"));
        assertThatThrownBy(() -> catalog.createResource(IDENTIFIER, ResourceType.FILE, null, true))
                .isInstanceOf(Catalog.ResourceAlreadyExistException.class)
                .hasMessage("Cannot create Resource demo.weights.bin: Name conflict");
    }

    @Test
    void ordinaryQueryValidatesResponseResourceName() throws Exception {
        String other =
                "{\"name\":\"other.bin\",\"resourceType\":\"file\",\"uri\":\"file:///other.bin\","
                        + "\"size\":1,\"lastModifiedTime\":1}";
        server.enqueue(new MockResponse().setBody(other));
        assertThatThrownBy(() -> catalog.getResource(IDENTIFIER))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("other.bin");
        String upper =
                "{\"name\":\"WEIGHTS.BIN\",\"resourceType\":\"file\","
                        + "\"uri\":\"file:///weights.bin\",\"size\":1,\"lastModifiedTime\":1}";
        server.enqueue(new MockResponse().setBody(upper));
        assertThatThrownBy(() -> catalog.getResource(IDENTIFIER))
                .isInstanceOf(IllegalArgumentException.class);
        Options insensitiveOptions = new Options(catalog.options());
        insensitiveOptions.set("case-sensitive", "false");
        try (RESTCatalog insensitive =
                new RESTCatalog(CatalogContext.create(insensitiveOptions), false)) {
            server.enqueue(new MockResponse().setBody(upper));
            assertThat(insensitive.getResource(IDENTIFIER).uri()).isEqualTo("file:///weights.bin");
        }
    }

    @Test
    void caseInsensitiveLookupUsesCanonicalResponseNameForTypedResources(
            @TempDir java.nio.file.Path tempDir) throws Exception {
        Options insensitiveOptions = new Options(catalog.options());
        insensitiveOptions.set("case-sensitive", "false");
        insensitiveOptions.set("data-token.enabled", "true");
        try (RESTCatalog insensitive =
                new RESTCatalog(CatalogContext.create(insensitiveOptions), false)) {
            for (String[] spec :
                    new String[][] {
                        {"jar", "sample.jar", "SAMPLE.JAR"},
                        {"py", "script.py", "SCRIPT.PY"}
                    }) {
                ResourceType type = ResourceType.fromValue(spec[0]);
                String canonicalName = spec[1];
                String requestedName = spec[2];
                Identifier requested = Identifier.create("db", requestedName);
                Identifier canonical = Identifier.create("db", canonicalName);

                int requestsBeforeCreate = server.getRequestCount();
                assertThatThrownBy(() -> insensitive.createResource(requested, type, null, false))
                        .isInstanceOf(IllegalArgumentException.class);
                assertThat(server.getRequestCount()).isEqualTo(requestsBeforeCreate);

                java.nio.file.Path localFile = tempDir.resolve(canonicalName);
                byte[] content = ("bytes-" + canonicalName).getBytes(StandardCharsets.UTF_8);
                Files.write(localFile, content);
                String uri = localFile.toUri().toASCIIString();

                String ordinaryBody =
                        "{\"name\":\""
                                + canonicalName
                                + "\",\"resourceType\":\""
                                + spec[0]
                                + "\",\"uri\":\""
                                + uri
                                + "\",\"size\":"
                                + content.length
                                + ",\"lastModifiedTime\":1}";
                String versionBody =
                        "{\"name\":\""
                                + canonicalName
                                + "\",\"resourceType\":\""
                                + spec[0]
                                + "\",\"version\":0,\"alias\":\"stable\",\"uri\":\""
                                + uri
                                + "\",\"size\":"
                                + content.length
                                + ",\"lastModifiedTime\":1}";
                String tokenBody =
                        "{\"token\":{\"test-id\":\""
                                + canonicalName
                                + "\"},\"expiresAtMillis\":"
                                + (System.currentTimeMillis() + 7_200_000)
                                + "}";

                server.enqueue(new MockResponse().setBody(ordinaryBody));
                Resource resource = insensitive.getResource(requested);
                assertThat(resource.name()).isEqualTo(canonicalName);
                assertThat(resource.fullName()).isEqualTo(canonical.getFullName());
                assertThat(server.takeRequest().getPath())
                        .isEqualTo("/v1/test/databases/db/resources/" + requestedName);

                server.enqueue(new MockResponse().setBody(versionBody));
                ResourceVersion byVersion = insensitive.getResourceVersion(requested, 0);
                assertThat(byVersion.identifier()).isEqualTo(canonical);
                assertThat(byVersion.name()).isEqualTo(canonicalName);
                assertThat(byVersion.version()).isZero();
                assertThat(server.takeRequest().getPath())
                        .isEqualTo(
                                "/v1/test/databases/db/resources/" + requestedName + "/versions/0");

                server.enqueue(new MockResponse().setBody(versionBody));
                ResourceVersion byAlias =
                        insensitive.getResourceVersionByAlias(requested, "stable");
                assertThat(byAlias.identifier()).isEqualTo(canonical);
                assertThat(byAlias.name()).isEqualTo(canonicalName);
                assertThat(byAlias.alias()).contains("stable");
                assertThat(server.takeRequest().getPath())
                        .isEqualTo(
                                "/v1/test/databases/db/resources/"
                                        + requestedName
                                        + "/aliases/stable");

                server.enqueue(new MockResponse().setBody(tokenBody));
                assertThat(byAlias.toBytes()).isEqualTo(content);
                assertThat(server.takeRequest().getPath())
                        .isEqualTo("/v1/test/databases/db/tables/" + canonicalName + "/token");
            }
            for (String[] unicodeMismatch :
                    new String[][] {
                        {"k.jar", "\u212a.jar"},
                        {"sample.jar", "\u017fample.jar"}
                    }) {
                Identifier requested = Identifier.create("db", unicodeMismatch[0]);
                server.enqueue(
                        new MockResponse()
                                .setBody(
                                        "{\"name\":\""
                                                + unicodeMismatch[1]
                                                + "\",\"resourceType\":\"jar\",\"version\":0,"
                                                + "\"alias\":\"stable\",\"uri\":\"file:///x.jar\","
                                                + "\"size\":1,\"lastModifiedTime\":1}"));
                assertThatThrownBy(() -> insensitive.getResourceVersionByAlias(requested, "stable"))
                        .isInstanceOf(RESTException.class)
                        .hasMessageContaining("GetResourceVersionResponse");
            }
        }
    }

    private AtomicInteger failAfterVersionCommit(int status, String alias) {
        AtomicInteger versions = new AtomicInteger();
        server.setDispatcher(
                new Dispatcher() {
                    @Override
                    public MockResponse dispatch(RecordedRequest request) {
                        if (!VERSIONS_PATH.equals(request.getPath())) {
                            return new MockResponse();
                        }
                        if (alias != null && versions.get() > 0) {
                            return failure(409);
                        }
                        // Commit first, then report a transient failure to the client.
                        return versions.incrementAndGet() == 1
                                ? failure(status)
                                : new MockResponse();
                    }
                });
        return versions;
    }

    private static MockResponse failure(int status) {
        return new MockResponse()
                .setResponseCode(status)
                .setHeader("Content-Type", "application/json")
                .setBody("{\"code\":" + status + ",\"message\":\"Failure after commit\"}");
    }
}
