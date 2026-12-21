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

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/** Opt-in tests against a real DLF endpoint with a shared local file system. */
class ResourceDlfITCase {
    @TempDir Path directory;
    private RESTCatalog catalog;
    private String database;
    private final String resourceSuffix = UUID.randomUUID().toString().replace("-", "");
    private final List<Identifier> owned = new ArrayList<>();

    @BeforeEach
    void openCatalog() throws Exception {
        String uri = System.getProperty("resource.integration.uri");
        assumeTrue(uri != null, "Set resource.integration.uri to enable real DLF integration");
        Options options = new Options();
        options.set("uri", uri);
        options.set(
                "warehouse", System.getProperty("resource.integration.warehouse", "test_catalog"));
        // Local fixture skips signature verification; use DLF signing and JSON headers.
        options.set("token.provider", "dlf");
        options.set("dlf.access-key-id", "local-test");
        options.set("dlf.access-key-secret", "local-test");
        options.set("dlf.region", "cn-hangzhou");
        options.set("data-token.enabled", "false");
        catalog = new RESTCatalog(CatalogContext.create(options));
        database = System.getProperty("resource.integration.database");
        if (database == null) {
            database = "resource_it_" + UUID.randomUUID().toString().replace("-", "");
            catalog.createDatabase(database, false, Collections.emptyMap());
        }
    }

    @AfterEach
    void cleanUp() throws Exception {
        if (catalog != null) {
            try {
                for (Identifier id : owned) {
                    catalog.dropResource(id, true);
                }
                if (database != null
                        && System.getProperty("resource.integration.database") == null) {
                    catalog.dropDatabase(database, true, true);
                }
            } finally {
                catalog.close();
            }
        }
    }

    private Identifier identifier(String name) {
        int suffix = name.lastIndexOf('.');
        String uniqueName =
                name.substring(0, suffix) + "_" + resourceSuffix + name.substring(suffix);
        return Identifier.create(database, uniqueName);
    }

    private Resource file(Identifier id, String contents) throws Exception {
        Path path = directory.resolve(UUID.randomUUID() + ".bin");
        byte[] data = contents.getBytes(StandardCharsets.UTF_8);
        Files.write(path, data);
        return Resource.toResource(
                ResourceType.FILE,
                id,
                "integration",
                path.toUri().toString(),
                data.length,
                Files.getLastModifiedTime(path).toMillis(),
                null);
    }

    private void createOwnedResource(Identifier id, Resource resource, String alias)
            throws Exception {
        catalog.createResource(id, resource.resourceType(), resource.comment().orElse(null), false);
        owned.add(id);
        catalog.createResourceVersion(
                id,
                new ResourceFileSpec(resource.uri(), resource.size(), resource.lastModifiedTime()),
                alias);
    }

    private void assertContents(Resource resource, String contents) {
        assertThat(resource.toBytes()).isEqualTo(contents.getBytes(StandardCharsets.UTF_8));
    }

    @Test
    void lifecycleReadsRealFilesAndKeepsOlderVersionIndependent() throws Exception {
        Identifier id = identifier("weights.bin");
        Resource a = file(id, "first file");
        createOwnedResource(id, a, "release-a");
        ResourceVersion first = catalog.getResourceVersionByAlias(id, "release-a");
        assertThat(first.version()).isNotNegative();
        assertContents(catalog.getResource(id), "first file");
        assertContents(catalog.getResourceVersion(id, first.version()), "first file");
        Resource b = file(id, "second file");
        catalog.createResourceVersion(
                id, new ResourceFileSpec(b.uri(), b.size(), b.lastModifiedTime()), "release-b");
        ResourceVersion second = catalog.getResourceVersionByAlias(id, "release-b");
        assertThat(second.version()).isGreaterThan(first.version());
        Resource c = file(id, "replacement of first file");
        ResourceVersion replaced =
                catalog.updateResourceVersion(
                        id,
                        first.version(),
                        new ResourceFileSpec(c.uri(), c.size(), c.lastModifiedTime()));
        assertThat(replaced.version()).isEqualTo(first.version());
        assertThat(replaced.alias()).contains("release-a");
        assertThat(replaced.uri()).isEqualTo(c.uri());
        assertThat(replaced.size()).isEqualTo(c.size());
        assertThat(replaced.lastModifiedTime()).isEqualTo(c.lastModifiedTime());
        assertContents(replaced, "replacement of first file");
        assertContents(
                catalog.getResourceVersion(id, first.version()), "replacement of first file");
        assertContents(catalog.getResource(id), "second file");
        catalog.deleteResourceVersion(id, second.version());
        assertContents(catalog.getResource(id), "replacement of first file");
        catalog.deleteResourceVersion(id, first.version());
        assertThat(catalog.listResources(database)).contains(id.getObjectName());
        assertThat(catalog.listResourceVersions(id)).isEmpty();
        assertThat(
                        catalog.listResourceDetailsPaged(database, 10, null, id.getObjectName())
                                .getElements())
                .isEmpty();
        assertThatThrownBy(() -> catalog.getResource(id))
                .isInstanceOf(ResourceFileNotAvailableException.class);
        catalog.dropResource(id, false);
        assertThat(Files.exists(java.nio.file.Paths.get(java.net.URI.create(a.uri())))).isTrue();
    }

    @Test
    void aliasesAndPaginationUseAllocatedVersionsAndTerminate() throws Exception {
        Identifier id = identifier("library.jar");
        Resource data = file(id, "jar bytes");
        createOwnedResource(id, data, null);
        int first = catalog.listResourceVersions(id).get(0).version();
        catalog.createResourceVersion(
                id, new ResourceFileSpec(data.uri(), data.size(), data.lastModifiedTime()), null);
        int second =
                catalog.listResourceVersions(id).stream()
                        .mapToInt(ResourceVersion::version)
                        .filter(number -> number != first)
                        .findFirst()
                        .getAsInt();
        catalog.createResourceVersion(
                id,
                new ResourceFileSpec(data.uri(), data.size(), data.lastModifiedTime()),
                "third");
        List<ResourceVersion> all = catalog.listResourceVersions(id);
        assertThat(all).hasSize(3);
        Set<Integer> expected =
                all.stream().map(ResourceVersion::version).collect(Collectors.toSet());
        assertThat(expected).hasSize(3).allMatch(number -> number >= 0);
        Set<Integer> numbers = new HashSet<>();
        String token = null;
        int pages = 0;
        do {
            PagedList<ResourceVersion> page = catalog.listResourceVersionsPaged(id, 1, token);
            for (ResourceVersion version : page.getElements()) {
                assertThat(numbers.add(version.version())).isTrue();
                assertContents(version, "jar bytes");
            }
            token = page.getNextPageToken();
            assertThat(++pages).isLessThanOrEqualTo(4);
        } while (token != null && !token.isEmpty());
        assertThat(numbers).isEqualTo(expected);
        catalog.setResourceVersionAlias(id, first, "first");
        assertThat(catalog.getResourceVersionByAlias(id, "first").version()).isEqualTo(first);
        catalog.setResourceVersionAlias(id, first, "renamed");
        assertThatThrownBy(() -> catalog.getResourceVersionByAlias(id, "first"))
                .isInstanceOf(Catalog.ResourceVersionNotExistException.class);
        assertThatThrownBy(() -> catalog.setResourceVersionAlias(id, second, "renamed"))
                .isInstanceOf(Catalog.ResourceVersionAlreadyExistException.class);
        catalog.deleteResourceVersionAlias(id, "renamed");
        assertThat(catalog.getResourceVersion(id, first).alias()).isEmpty();
        int missing = 0;
        while (numbers.contains(missing)) {
            missing++;
        }
        int missingVersion = missing;
        assertThatThrownBy(() -> catalog.getResourceVersion(id, missingVersion))
                .isInstanceOf(Catalog.ResourceVersionNotExistException.class);
    }

    @ParameterizedTest
    @ValueSource(strings = {"release-a", "Release_A-1.2", "20261207"})
    void allowedAliasesRoundTrip(String alias) throws Exception {
        Identifier id = identifier("alias_chars.bin");
        createOwnedResource(id, file(id, "alias file"), alias);
        ResourceVersion first = catalog.getResourceVersionByAlias(id, alias);
        assertContents(first, "alias file");
        String renamed = "renamed-" + alias;
        catalog.setResourceVersionAlias(id, first.version(), renamed);
        ResourceVersion selected = catalog.getResourceVersionByAlias(id, renamed);
        assertThat(selected.version()).isEqualTo(first.version());
        assertThat(selected.alias()).contains(renamed);
        assertContents(selected, "alias file");
        catalog.deleteResourceVersionAlias(id, renamed);
        assertThat(catalog.getResourceVersion(id, first.version()).alias()).isEmpty();
    }

    @Test
    void duplicatesSuffixesAndLegacyChangesKeepTheirContract() throws Exception {
        Identifier bin = identifier("weights.bin");
        Identifier jar = identifier("weights.jar");
        Resource a = file(bin, "old");
        createOwnedResource(bin, a, "initial");
        createOwnedResource(jar, file(jar, "jar"), null);
        Resource ignored = file(bin, "ignored");
        catalog.createResource(bin, ignored.resourceType(), ignored.comment().orElse(null), true);
        assertThat(catalog.listResourceVersions(bin)).hasSize(1);
        assertContents(catalog.getResource(bin), "old");
        assertThatThrownBy(
                        () ->
                                catalog.createResource(
                                        bin, a.resourceType(), a.comment().orElse(null), false))
                .isInstanceOf(Catalog.ResourceAlreadyExistException.class);
        ResourceVersion initial = catalog.getResourceVersionByAlias(bin, "initial");
        Path relocatedFile = directory.resolve("relocated.bin");
        Files.move(java.nio.file.Paths.get(java.net.URI.create(a.uri())), relocatedFile);
        String relocatedUri = relocatedFile.toUri().toString();
        catalog.alterResource(
                bin,
                Arrays.asList(
                        ResourceChange.updateUri(relocatedUri),
                        ResourceChange.updateComment("new comment")),
                false);
        ResourceVersion latest = catalog.getResourceVersionByAlias(bin, "initial");
        assertThat(latest.version()).isEqualTo(initial.version());
        assertThat(latest.alias()).contains("initial");
        assertThat(latest.uri()).isEqualTo(relocatedUri);
        assertContents(latest, "old");
        assertContents(catalog.getResource(bin), "old");
        assertThat(latest.size()).isEqualTo(a.size());
        assertThat(latest.size()).isEqualTo(Files.size(relocatedFile));
        assertThat(latest.lastModifiedTime()).isEqualTo(a.lastModifiedTime());
        assertThat(latest.lastModifiedTime())
                .isEqualTo(Files.getLastModifiedTime(relocatedFile).toMillis());
        assertThat(latest.comment()).contains("new comment");
        assertThat(catalog.listResourceVersions(bin)).hasSize(1);
        assertThat(catalog.listResources(database))
                .contains(bin.getObjectName(), jar.getObjectName());
    }

    @Test
    void logicalResourceCanRegisterItsFirstVersion() throws Exception {
        Identifier id = identifier("pending.bin");
        catalog.createResource(id, ResourceType.FILE, "pending", false);
        owned.add(id);
        assertThat(catalog.listResources(database)).contains(id.getObjectName());
        assertThat(catalog.listResourceVersions(id)).isEmpty();
        assertThat(
                        catalog.listResourceDetailsPaged(database, 10, null, id.getObjectName())
                                .getElements())
                .isEmpty();
        assertThatThrownBy(() -> catalog.getResource(id))
                .isInstanceOf(ResourceFileNotAvailableException.class);
        Resource data = file(id, "repaired");
        catalog.createResource(id, data.resourceType(), data.comment().orElse(null), true);
        assertThat(catalog.listResourceVersions(id)).isEmpty();
        catalog.createResourceVersion(
                id,
                new ResourceFileSpec(data.uri(), data.size(), data.lastModifiedTime()),
                "repair");
        assertContents(catalog.getResource(id), "repaired");
    }
}
