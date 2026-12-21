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

import org.apache.paimon.PagedList;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.ResolvingFileIO;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.options.Options;
import org.apache.paimon.rest.exceptions.ForbiddenException;
import org.apache.paimon.rest.responses.GetTableTokenResponse;
import org.apache.paimon.rest.responses.PagedResponse;
import org.apache.paimon.utils.InstantiationUtil;

import okhttp3.mockwebserver.Dispatcher;
import okhttp3.mockwebserver.MockResponse;
import okhttp3.mockwebserver.MockWebServer;
import okhttp3.mockwebserver.RecordedRequest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** Resource reads must preserve file locations and follow server pagination. */
class ResourceFileIOTest {

    @Test
    void taskCopiesReuseBackendsWithoutSharingOtherCatalogs() throws Exception {
        for (String name : new String[] {"weights.bin"}) {
            Identifier id = Identifier.create("demo", name);
            RESTApi api = mock(RESTApi.class);
            when(api.loadTableToken(id))
                    .thenReturn(
                            new GetTableTokenResponse(
                                    Collections.singletonMap(
                                            "scope-test", UUID.randomUUID().toString()),
                                    System.currentTimeMillis() + 7_200_000));
            Options options = options();
            CatalogContext context = CatalogContext.create(options);
            Path path = new Path("file:///tmp/" + name);
            UUID scope = UUID.randomUUID();
            RESTTokenFileIO io = new RESTTokenFileIO(context, api, id, path, scope);
            FileIO backend = io.fileIO();
            byte[] task = InstantiationUtil.serializeObject(io);
            for (int i = 0; i < 8; i++) {
                RESTTokenFileIO copy =
                        InstantiationUtil.deserializeObject(task, getClass().getClassLoader());
                assertThat(copy.fileIO()).isSameAs(backend);
                assertThat(copy.fileIO()).isSameAs(backend);
            }
            RESTTokenFileIO anotherCatalog =
                    new RESTTokenFileIO(
                            CatalogContext.create(options), api, id, path, UUID.randomUUID());
            assertThat(anotherCatalog.fileIO()).isNotSameAs(backend);
        }
    }

    @Test
    void tableBackendsKeepTheirTokenOnlyCacheKey() throws Exception {
        RESTApi api = mock(RESTApi.class);
        Identifier id = Identifier.create("demo", "table");
        when(api.loadTableToken(id))
                .thenReturn(
                        new GetTableTokenResponse(
                                Collections.singletonMap("test-id", UUID.randomUUID().toString()),
                                System.currentTimeMillis() + 7_200_000));
        Path path = new Path("file:///tmp/table");
        FileIO first =
                new RESTTokenFileIO(CatalogContext.create(options()), api, id, path).fileIO();
        FileIO other =
                new RESTTokenFileIO(CatalogContext.create(options()), api, id, path).fileIO();
        assertThat(other).isSameAs(first);
    }

    @Test
    void sharedCredentialsDoNotReuseAFileSystemForAnotherUri() throws Exception {
        Options options = options();
        long expiration = System.currentTimeMillis() + 3_600_000;
        GetTableTokenResponse response =
                new GetTableTokenResponse(
                        Collections.singletonMap("test-token-id", UUID.randomUUID().toString()),
                        expiration);
        RESTApi api = mock(RESTApi.class);
        CatalogContext context = CatalogContext.create(options);
        Identifier id = Identifier.create("demo", "weights.bin");
        when(api.loadTableToken(id)).thenReturn(response);
        UUID scope = UUID.randomUUID();
        FileIO local =
                new RESTTokenFileIO(context, api, id, new Path("file:///tmp/a"), scope).fileIO();
        FileIO localAgain =
                new RESTTokenFileIO(context, api, id, new Path("file:///tmp/b"), scope).fileIO();
        FileIO remote =
                new RESTTokenFileIO(context, api, id, new Path("hdfs://localhost:9000/a"), scope)
                        .fileIO();
        FileIO otherAuthority =
                new RESTTokenFileIO(context, api, id, new Path("hdfs://localhost:9001/a"), scope)
                        .fileIO();
        assertThat(local).isInstanceOf(LocalFileIO.class);
        assertThat(localAgain).isSameAs(local);
        assertThat(remote).isNotSameAs(local);
        assertThat(otherAuthority).isNotSameAs(remote);
    }

    @Test
    void catalogContextsKeepTheirConfiguredBackends() throws Exception {
        RESTApi api = mock(RESTApi.class);
        Identifier id = Identifier.create("demo", "weights.bin");
        when(api.loadTableToken(id))
                .thenReturn(
                        new GetTableTokenResponse(
                                Collections.singletonMap(
                                        "test-token-id", UUID.randomUUID().toString()),
                                System.currentTimeMillis() + 3_600_000));
        CatalogContext localContext = CatalogContext.create(options());
        Options resolving = options();
        resolving.set("resolving-file-io.enabled", "true");
        CatalogContext resolvingContext = CatalogContext.create(resolving);
        Path path = new Path("file:///tmp/a");
        UUID scope = UUID.randomUUID();
        FileIO local = new RESTTokenFileIO(localContext, api, id, path, scope).fileIO();
        FileIO resolved =
                new RESTTokenFileIO(resolvingContext, api, id, path, UUID.randomUUID()).fileIO();
        assertThat(local).isInstanceOf(LocalFileIO.class);
        assertThat(resolved).isInstanceOf(ResolvingFileIO.class).isNotSameAs(local);
        assertThat(
                        new RESTTokenFileIO(localContext, api, id, new Path("file:///tmp/b"), scope)
                                .fileIO())
                .isSameAs(local);
    }

    @Test
    void existingPagingUtilityKeepsItsEmptyPageBehavior() {
        AtomicInteger calls = new AtomicInteger();
        String[] tokens = {null, "0", " "};
        List<String> result =
                PagedList.listAllFromPagedApi(
                        token -> {
                            int page = calls.getAndIncrement();
                            assertThat(token).isEqualTo(tokens[page]);
                            if (page == 0) {
                                return new PagedList<>(Collections.emptyList(), "0");
                            }
                            if (page == 1) {
                                return new PagedList<>(null, " ");
                            }
                            return new PagedList<>(Collections.singletonList("last-page"), null);
                        });
        assertThat(result).isEmpty();
        assertThat(calls.get()).isEqualTo(1);
    }

    @Test
    void absentResourceArraysKeepTheirCursor() throws Exception {
        try (MockWebServer server = new MockWebServer()) {
            server.start();
            Options options = options();
            options.set("uri", server.url("/").toString());
            try (RESTCatalog catalog = new RESTCatalog(CatalogContext.create(options), false)) {
                for (int i = 0; i < 3; i++) {
                    server.enqueue(new MockResponse().setBody("{\"nextPageToken\":\"0\"}"));
                }
                List<PagedList<?>> pages =
                        Arrays.asList(
                                catalog.listResourcesPaged("demo", 1, null, null),
                                catalog.listResourceDetailsPaged("demo", 1, null, null),
                                catalog.listResourcesPagedGlobally(null, null, 1, null));
                for (PagedList<?> page : pages) {
                    assertThat(page.getElements()).isEmpty();
                    assertThat(page.getNextPageToken()).isEqualTo("0");
                }
                assertThat(server.getRequestCount()).isEqualTo(3);
            }
        }
    }

    @Test
    void emptyIntermediatePagesDoNotTruncateResults() throws Exception {
        try (RESTCatalog catalog = new RESTCatalog(CatalogContext.create(options()), false)) {
            AtomicInteger calls = new AtomicInteger();
            List<String> values =
                    catalog.api()
                            .listResourceDataFromPageApi(
                                    params -> {
                                        int page = calls.getAndIncrement();
                                        assertThat(params.get("pageToken"))
                                                .isEqualTo(page == 0 ? null : "0");
                                        return new PagedResponse<String>() {
                                            @Override
                                            public List<String> data() {
                                                return page == 0
                                                        ? Collections.emptyList()
                                                        : Collections.singletonList("second-page");
                                            }

                                            @Override
                                            public String getNextPageToken() {
                                                return page == 0 ? "0" : null;
                                            }
                                        };
                                    });
            assertThat(values).containsExactly("second-page");
            assertThat(calls.get()).isEqualTo(2);
        }
    }

    @Test
    void tokenAuthorizedResourceReadsBypassContentCacheAcrossResources(
            @TempDir java.nio.file.Path tempDir) throws Exception {
        java.nio.file.Path file = tempDir.resolve("shared.bin");
        byte[] content = "secret-weights".getBytes(StandardCharsets.UTF_8);
        Files.write(file, content);
        String uri = file.toUri().toString();
        AtomicInteger deniedTokenCalls = new AtomicInteger();
        try (MockWebServer server = new MockWebServer()) {
            server.setDispatcher(
                    new Dispatcher() {
                        @Override
                        public MockResponse dispatch(RecordedRequest request) {
                            String path = request.getPath();
                            if ("/v1/test/databases/demo/resources/allowed.bin".equals(path)) {
                                return new MockResponse()
                                        .setBody(
                                                "{\"name\":\"allowed.bin\",\"resourceType\":\"file\","
                                                        + "\"uri\":\""
                                                        + uri
                                                        + "\",\"size\":"
                                                        + content.length
                                                        + ",\"lastModifiedTime\":1}");
                            }
                            if ("/v1/test/databases/demo/resources/denied.bin".equals(path)) {
                                return new MockResponse()
                                        .setBody(
                                                "{\"name\":\"denied.bin\",\"resourceType\":\"file\","
                                                        + "\"uri\":\""
                                                        + uri
                                                        + "\",\"size\":"
                                                        + content.length
                                                        + ",\"lastModifiedTime\":1}");
                            }
                            if ("/v1/test/databases/demo/tables/allowed.bin/token".equals(path)) {
                                return new MockResponse()
                                        .setBody(
                                                "{\"token\":{\"test-id\":\"allowed\"},\"expiresAtMillis\":"
                                                        + (System.currentTimeMillis() + 7_200_000)
                                                        + "}");
                            }
                            if ("/v1/test/databases/demo/tables/denied.bin/token".equals(path)) {
                                deniedTokenCalls.incrementAndGet();
                                return new MockResponse()
                                        .setResponseCode(403)
                                        .setBody("{\"code\":403,\"message\":\"Forbidden\"}");
                            }
                            return new MockResponse().setResponseCode(404);
                        }
                    });
            server.start();
            Options options = options();
            options.set("uri", server.url("/").toString());
            options.set("data-token.enabled", "true");
            options.set("local-cache.enabled", "true");
            options.set("local-cache.whitelist", "meta,global-index,data");
            try (RESTCatalog catalog = new RESTCatalog(CatalogContext.create(options), false)) {
                assertThat(catalog.getResource(Identifier.create("demo", "allowed.bin")).toBytes())
                        .isEqualTo(content);
                assertThatThrownBy(
                                () ->
                                        catalog.getResource(Identifier.create("demo", "denied.bin"))
                                                .toBytes())
                        .isInstanceOf(ForbiddenException.class);
                assertThat(deniedTokenCalls.get()).isGreaterThanOrEqualTo(1);
            }
        }
    }

    @Test
    void localhostFileUriReadsAcrossTokenAndResolverModes(@TempDir java.nio.file.Path tempDir)
            throws Exception {
        java.nio.file.Path file = tempDir.resolve("localhost.bin");
        byte[] content = "localhost-bytes".getBytes(StandardCharsets.UTF_8);
        Files.write(file, content);
        String rawPath = file.toUri().getRawPath();
        String localhostUri = "file://localhost" + rawPath;
        String remoteUri = "file://archive.example" + rawPath;
        try (MockWebServer server = new MockWebServer()) {
            server.setDispatcher(
                    new Dispatcher() {
                        @Override
                        public MockResponse dispatch(RecordedRequest request) {
                            String path = request.getPath();
                            if ("/v1/test/databases/demo/resources/local.bin".equals(path)) {
                                return new MockResponse()
                                        .setBody(
                                                "{\"name\":\"local.bin\",\"resourceType\":\"file\","
                                                        + "\"uri\":\""
                                                        + localhostUri
                                                        + "\",\"size\":"
                                                        + content.length
                                                        + ",\"lastModifiedTime\":1}");
                            }
                            if ("/v1/test/databases/demo/resources/remote.bin".equals(path)) {
                                return new MockResponse()
                                        .setBody(
                                                "{\"name\":\"remote.bin\",\"resourceType\":\"file\","
                                                        + "\"uri\":\""
                                                        + remoteUri
                                                        + "\",\"size\":"
                                                        + content.length
                                                        + ",\"lastModifiedTime\":1}");
                            }
                            if ("/v1/test/databases/demo/tables/local.bin/token".equals(path)
                                    || "/v1/test/databases/demo/tables/remote.bin/token"
                                            .equals(path)) {
                                return new MockResponse()
                                        .setBody(
                                                "{\"token\":{\"test-id\":\""
                                                        + UUID.randomUUID()
                                                        + "\"},\"expiresAtMillis\":"
                                                        + (System.currentTimeMillis() + 7_200_000)
                                                        + "}");
                            }
                            return new MockResponse().setResponseCode(404);
                        }
                    });
            server.start();
            boolean[][] modes = {{false, false}, {true, false}, {true, true}};
            for (boolean[] mode : modes) {
                Options options = options();
                options.set("uri", server.url("/").toString());
                options.set("data-token.enabled", String.valueOf(mode[0]));
                options.set("resolving-file-io.enabled", String.valueOf(mode[1]));
                try (RESTCatalog catalog = new RESTCatalog(CatalogContext.create(options), false)) {
                    assertThat(
                                    catalog.getResource(Identifier.create("demo", "local.bin"))
                                            .toBytes())
                            .isEqualTo(content);
                    org.apache.paimon.resource.Resource remote =
                            catalog.getResource(Identifier.create("demo", "remote.bin"));
                    assertThat(remote.uri()).isEqualTo(remoteUri);
                    assertThatThrownBy(remote::toBytes)
                            .isInstanceOf(IllegalArgumentException.class)
                            .hasMessageContaining("Unsupported authority");
                }
            }
        }
    }

    private Options options() {
        Options options = new Options();
        options.set("uri", "http://localhost:1");
        options.set("prefix", "test");
        options.set("token.provider", "bear");
        options.set("token", "test-token");
        return options;
    }
}
