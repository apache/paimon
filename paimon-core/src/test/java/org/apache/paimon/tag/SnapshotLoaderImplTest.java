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

package org.apache.paimon.tag;

import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.options.Options;
import org.apache.paimon.rest.RESTApi;
import org.apache.paimon.rest.RESTCatalog;
import org.apache.paimon.rest.RESTCatalogInternalOptions;
import org.apache.paimon.rest.RESTCatalogOptions;
import org.apache.paimon.rest.responses.GetVersionSnapshotResponse;
import org.apache.paimon.table.CatalogEnvironment;
import org.apache.paimon.table.Instant;
import org.apache.paimon.utils.SnapshotLoader;

import okhttp3.mockwebserver.MockResponse;
import okhttp3.mockwebserver.MockWebServer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.concurrent.TimeUnit;

import static org.apache.paimon.utils.SnapshotManagerTest.createSnapshotWithMillis;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

/** Tests for {@link SnapshotLoaderImpl}. */
class SnapshotLoaderImplTest {
    @ParameterizedTest
    @CsvSource({"main,main-uuid", "dev,branch-uuid", "main,", "dev,"})
    void testRollbackPreservesTableUuid(String branch, String uuid) throws Exception {
        Catalog catalog = mock(Catalog.class);
        Identifier identifier = new Identifier("db", "table", branch);
        CatalogEnvironment environment = environment(catalog, identifier, uuid);
        Instant instant = Instant.tag("checkpoint");

        environment.snapshotLoader().rollback(instant);

        verify(catalog).rollbackTo(identifier, uuid, instant, null);
    }

    @ParameterizedTest
    @ValueSource(strings = {"main", "dev"})
    void testCopyWithinBranchKeepsTableUuid(String branch) throws Exception {
        Catalog catalog = mock(Catalog.class);
        // The main branch also has an implicit null spelling.
        Identifier identifier =
                "main".equals(branch)
                        ? Identifier.create("db", "table")
                        : new Identifier("db", "table", branch);
        SnapshotLoader loader = environment(catalog, identifier, "table-uuid").snapshotLoader();
        Instant instant = Instant.snapshot(1L);

        loader.copyWithBranch(branch).rollback(instant);

        verify(catalog)
                .rollbackTo(new Identifier("db", "table", branch), "table-uuid", instant, null);
    }

    @ParameterizedTest
    @CsvSource({"main,dev", "dev,main"})
    void testCopyToAnotherBranchDoesNotReuseSourceUuid(String source, String target)
            throws Exception {
        Catalog catalog = mock(Catalog.class);
        SnapshotLoader loader =
                environment(catalog, new Identifier("db", "table", source), "source-uuid")
                        .snapshotLoader();
        Instant instant = Instant.snapshot(1L);

        loader.copyWithBranch(target).rollback(instant);

        verify(catalog).rollbackTo(new Identifier("db", "table", target), null, instant, null);
    }

    @Test
    void testLoadSnapshotByIdFromBranch() throws Exception {
        try (MockWebServer server = new MockWebServer()) {
            server.start();
            Options options = new Options();
            options.set(RESTCatalogOptions.URI, server.url("/").toString());
            options.set(RESTCatalogOptions.TOKEN_PROVIDER, "bear");
            options.set(RESTCatalogOptions.TOKEN, "token");
            options.set(RESTCatalogInternalOptions.PREFIX, "catalog");
            SnapshotLoader loader =
                    new SnapshotLoaderImpl(
                                    () -> new RESTCatalog(CatalogContext.create(options), false),
                                    Identifier.create("db", "table"),
                                    null)
                            .copyWithBranch("dev");
            Snapshot snapshot = createSnapshotWithMillis(1, 1000);
            server.enqueue(
                    new MockResponse()
                            .setBody(RESTApi.toJson(new GetVersionSnapshotResponse(snapshot))));
            assertThat(loader.load(1L)).contains(snapshot);
            assertThat(server.takeRequest(5, TimeUnit.SECONDS).getPath())
                    .isEqualTo("/v1/catalog/databases/db/tables/table%24branch_dev/snapshots/1");

            server.enqueue(new MockResponse().setResponseCode(501).setBody("{}"));
            assertThat(loader.load(1L)).isEmpty();
            server.enqueue(new MockResponse().setResponseCode(403).setBody("{}"));
            assertThatThrownBy(() -> loader.load(1L))
                    .isInstanceOf(Catalog.TableNoPermissionException.class);
        }
    }

    private CatalogEnvironment environment(Catalog catalog, Identifier identifier, String uuid) {
        return new CatalogEnvironment(
                identifier, uuid, () -> catalog, null, null, null, true, false);
    }
}
