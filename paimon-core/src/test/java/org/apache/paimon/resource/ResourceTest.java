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

package org.apache.paimon.resource;

import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.ResolvingFileIO;
import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.options.Options;
import org.apache.paimon.utils.InstantiationUtil;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.HashSet;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.mock;

/** Tests for {@link Resource}. */
public class ResourceTest {

    @TempDir Path tempDir;

    @Test
    void testConflictMessagesPreserveContextAndOptionalAlias() throws Exception {
        Identifier identifier = Identifier.create("demo", "weights.bin");
        IllegalStateException cause = new IllegalStateException("Name conflict");
        Catalog.ResourceAlreadyExistException conflict =
                new Catalog.ResourceAlreadyExistException(
                        identifier,
                        "Cannot create Resource demo.weights.bin: TABLE: Name conflict",
                        cause);
        Catalog.ResourceAlreadyExistException restored = InstantiationUtil.clone(conflict);
        assertThat(restored.identifier()).isEqualTo(identifier);
        assertThat(restored)
                .hasMessage(conflict.getMessage())
                .hasCauseInstanceOf(IllegalStateException.class);
        assertThat(restored.getCause()).hasMessage("Name conflict");
        Catalog.ResourceVersionAlreadyExistException unnamed =
                new Catalog.ResourceVersionAlreadyExistException(identifier, null, cause);
        assertThat(unnamed)
                .hasMessage("Resource version demo.weights.bin already exists.")
                .hasCause(cause);
        assertThat(unnamed.alias()).isNull();
        Catalog.ResourceVersionAlreadyExistException named =
                new Catalog.ResourceVersionAlreadyExistException(identifier, "release-a");
        assertThat(named).hasMessage("Resource version demo.weights.bin:release-a already exists.");
    }

    @Test
    void testResourceTypeAndMetadataSurviveSerialization() throws Exception {
        for (ResourceType type : ResourceType.values()) {
            String name =
                    type == ResourceType.JAR
                            ? "library.jar"
                            : type == ResourceType.PY ? "library.py" : "weights.bin";
            Identifier identifier = Identifier.create("demo", name);
            Resource resource = Resource.toResource(type, identifier, "weights", "/file", 10L, 20L);
            Resource same = new ResourceImpl(type, identifier, "weights", "/file", 10L, 20L, null);
            assertThat(resource.resourceType()).isEqualTo(type);
            assertThat(resource.name()).isEqualTo(name);
            assertThat(resource.fullName()).isEqualTo(identifier.getFullName());
            assertThat(resource.comment()).contains("weights");
            assertThat(resource.uri()).isEqualTo("/file");
            assertThat(resource.size()).isEqualTo(10L);
            assertThat(resource.lastModifiedTime()).isEqualTo(20L);
            assertThat(resource).isEqualTo(same);
            assertThat(resource.hashCode()).isEqualTo(same.hashCode());
            assertThat(InstantiationUtil.clone(resource)).isEqualTo(resource);
        }
    }

    @Test
    void testResourceTypesRemainDistinctInCollections() {
        Identifier identifier = Identifier.create("demo", "weights.bin");
        Resource file = Resource.toResource(ResourceType.FILE, identifier, null, "/file", 1L, 1L);
        Resource archive =
                Resource.toResource(ResourceType.ARCHIVE, identifier, null, "/file", 1L, 1L);
        assertThat(file).isNotEqualTo(archive);
        assertThat(archive).isNotEqualTo(file);
        HashSet<Resource> resources = new HashSet<>();
        resources.add(file);
        resources.add(archive);
        assertThat(resources).hasSize(2);
    }

    @Test
    void testConstructionRejectsMissingTypeOrIdentifier() {
        Identifier identifier = Identifier.create("demo", "weights.bin");
        assertThatThrownBy(() -> Resource.toResource(null, identifier, null, "/file", 1L, 1L))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Resource type must not be null.");
        assertThatThrownBy(() -> new ResourceImpl(null, identifier, null, "/file", 1L, 1L, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Resource type must not be null.");
        assertThatThrownBy(
                        () -> Resource.toResource(ResourceType.FILE, null, null, "/file", 1L, 1L))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Resource identifier must not be null.");
        assertThatThrownBy(
                        () ->
                                new ResourceImpl(
                                        ResourceType.FILE, null, null, "/file", 1L, 1L, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Resource identifier must not be null.");
    }

    @Test
    void testTypedConstructionRejectsWrongSuffixes() {
        for (ResourceType type : new ResourceType[] {ResourceType.JAR, ResourceType.PY}) {
            for (String name : new String[] {"library", "library.bin", "library." + type.name()}) {
                Identifier identifier = Identifier.create("demo", name);
                assertThatThrownBy(
                                () -> Resource.toResource(type, identifier, null, "/file", 1L, 1L))
                        .isInstanceOf(IllegalArgumentException.class)
                        .hasMessageContaining(type.name() + " resource name must end with");
                assertThatThrownBy(
                                () ->
                                        new ResourceImpl(
                                                type, identifier, null, "/file", 1L, 1L, null))
                        .isInstanceOf(IllegalArgumentException.class)
                        .hasMessageContaining(type.name() + " resource name must end with");
            }
        }
    }

    @Test
    public void testCatalogWithoutResourceSupportHasUsableDefaults() {
        Catalog catalog = mock(Catalog.class, CALLS_REAL_METHODS);
        Identifier id = Identifier.create("db", "weights.bin");
        assertThatThrownBy(() -> catalog.listResources("db"))
                .isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> catalog.getResource(id))
                .isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> catalog.createResource(id, ResourceType.FILE, null, false))
                .isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> catalog.dropResource(id, false))
                .isInstanceOf(UnsupportedOperationException.class);
        assertThatThrownBy(() -> catalog.alterResource(id, Collections.emptyList(), false))
                .isInstanceOf(UnsupportedOperationException.class);
    }

    @Test
    public void testReadLocalResource() throws Exception {
        byte[] data = new byte[] {1, 2, 3, 4};
        Path file = tempDir.resolve("resource.bin");
        Files.write(file, data);

        Resource resource =
                Resource.toResource(
                        ResourceType.FILE,
                        Identifier.create("default", "resource"),
                        null,
                        file.toString(),
                        data.length,
                        Files.getLastModifiedTime(file).toMillis(),
                        LocalFileIO.create());

        assertThat(resource.toBytes()).isEqualTo(data);
        try (SeekableInputStream in = resource.newInputStream()) {
            assertThat(in.read()).isEqualTo(1);
        }
    }

    @Test
    public void testEncodedFileUrisAndPlainPaths() throws Exception {
        for (String name :
                new String[] {
                    "with space.bin", "plus+.bin", "percent%20.bin", "hash#.bin", "中文.bin"
                }) {
            Path file = tempDir.resolve(name);
            byte[] data = name.getBytes(StandardCharsets.UTF_8);
            Files.write(file, data);
            for (String location : new String[] {file.toUri().toString(), file.toString()}) {
                Resource resource =
                        Resource.toResource(
                                ResourceType.FILE,
                                Identifier.create("demo", "weights.bin"),
                                null,
                                location,
                                data.length,
                                0,
                                LocalFileIO.create());
                assertThat(resource.toBytes()).isEqualTo(data);
            }
        }
    }

    @Test
    public void testMetadataFactoryWithoutFileIO() {
        Resource resource =
                Resource.toResource(
                        ResourceType.FILE,
                        Identifier.create("demo", "weights.bin"),
                        "weights",
                        "/weights.bin",
                        42L,
                        10L);
        assertThat(resource.uri()).isEqualTo("/weights.bin");
        assertThat(resource.size()).isEqualTo(42L);
        assertThatThrownBy(resource::toBytes)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("has no FileIO");
        assertThatThrownBy(resource::newInputStream)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Retrieve it through a Catalog");
    }

    @Test
    void testPaimonPathTextKeepsSpacesAndHash() throws Exception {
        Files.write(tempDir.resolve("same"), "neighbour".getBytes(StandardCharsets.UTF_8));
        for (String name : new String[] {"same#part", "with space"}) {
            Path file = tempDir.resolve(name);
            byte[] contents = name.getBytes(StandardCharsets.UTF_8);
            Files.write(file, contents);
            String location = new org.apache.paimon.fs.Path(file.toUri()).toString();
            Resource resource =
                    Resource.toResource(
                            ResourceType.FILE,
                            Identifier.create("demo", "weights.bin"),
                            null,
                            location,
                            contents.length,
                            0,
                            LocalFileIO.create());
            assertThat(resource.toBytes()).isEqualTo(contents);
        }
    }

    @Test
    public void testVersionRejectsFullNameCollision() {
        Identifier target = Identifier.create("demo", "weights.bin");
        Identifier source = Identifier.create("unknown", "demo.weights.bin");
        assertThat(target).isNotEqualTo(source);
        assertThat(target.getFullName()).isEqualTo(source.getFullName());
        Resource resource =
                Resource.toResource(ResourceType.FILE, source, null, "/weights.bin", 1L, 1L, null);

        assertThatThrownBy(() -> new ResourceVersion(target, 0, null, resource))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Resource version file must belong to the same resource");
    }

    @Test
    void testFileUriAuthorityValidation() throws Exception {
        byte[] data = "local-contents".getBytes(StandardCharsets.UTF_8);
        Path file = tempDir.resolve("coincident.bin");
        Files.write(file, data);
        String rawPath = file.toUri().getRawPath();
        ResolvingFileIO resolving = new ResolvingFileIO();
        resolving.configure(CatalogContext.create(new Options()));
        for (FileIO io : new FileIO[] {LocalFileIO.create(), resolving}) {
            Resource remote =
                    Resource.toResource(
                            ResourceType.FILE,
                            Identifier.create("demo", "weights.bin"),
                            null,
                            "file://archive.example" + rawPath,
                            data.length,
                            0L,
                            io);
            assertThatThrownBy(remote::toBytes)
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("Unsupported authority");
            Resource localhost =
                    Resource.toResource(
                            ResourceType.FILE,
                            Identifier.create("demo", "weights.bin"),
                            null,
                            "file://localhost" + rawPath,
                            data.length,
                            0L,
                            io);
            assertThat(localhost.toBytes()).isEqualTo(data);
        }
    }
}
