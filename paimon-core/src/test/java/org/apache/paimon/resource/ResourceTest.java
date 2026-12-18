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

import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.fs.ByteArraySeekableStream;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.ResolvingFileIO;
import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.options.Options;
import org.apache.paimon.utils.IOFunction;
import org.apache.paimon.utils.InstantiationUtil;
import org.apache.paimon.utils.JsonSerdeUtil;

import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.databind.JsonNode;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link Resource} and {@link ResourceVersion}. */
public class ResourceTest {

    @TempDir java.nio.file.Path tempDir;

    @Test
    void testResourceTypeAndMetadataSurviveSerialization() throws Exception {
        for (ResourceType type : ResourceType.values()) {
            assertThat(ResourceType.fromValue(type.getValue())).isSameAs(type);
            assertThat(ResourceType.fromValue(type.name())).isSameAs(type);
            String name =
                    type == ResourceType.JAR
                            ? "library.jar"
                            : type == ResourceType.PY ? "library.py" : "weights.bin";
            Identifier identifier = Identifier.create("demo", name);
            Resource resource =
                    Resource.toResource(type, identifier, "weights", "/file", 10L, 20L, null);
            Resource same =
                    Resource.fromPath(
                            type, identifier, "weights", new Path("/file"), 10L, 20L, null);
            assertThat(resource.resourceType()).isEqualTo(type);
            assertThat(resource.identifier()).isEqualTo(identifier);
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
        Resource file =
                Resource.toResource(ResourceType.FILE, identifier, null, "/file", 1L, 1L, null);
        Resource archive =
                Resource.toResource(ResourceType.ARCHIVE, identifier, null, "/file", 1L, 1L, null);
        assertThat(file).isNotEqualTo(archive);
        assertThat(archive).isNotEqualTo(file);
        HashSet<Resource> resources = new HashSet<>();
        resources.add(file);
        resources.add(archive);
        assertThat(resources).hasSize(2);
    }

    @Test
    void testConstructionRejectsInvalidMetadata() {
        Identifier identifier = Identifier.create("demo", "weights.bin");
        assertThatThrownBy(() -> Resource.toResource(null, identifier, null, "/file", 1L, 1L, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Resource type must not be null.");
        assertThatThrownBy(
                        () ->
                                Resource.toResource(
                                        ResourceType.FILE, null, null, "/file", 1L, 1L, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Resource identifier must not be null.");
        for (String uri :
                new String[] {
                    null, "", " ", "same#part", "q?v1", "100%done", "//archive.example/a"
                }) {
            assertThatThrownBy(
                            () ->
                                    Resource.toResource(
                                            ResourceType.FILE, identifier, null, uri, 0L, 0L, null))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        assertThatThrownBy(
                        () ->
                                Resource.fromPath(
                                        ResourceType.FILE,
                                        identifier,
                                        null,
                                        new Path("//host_name/a"),
                                        0L,
                                        0L,
                                        null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Resource URI without a scheme must not contain an authority.");
        assertThatThrownBy(
                        () ->
                                Resource.toResource(
                                        ResourceType.FILE,
                                        identifier,
                                        null,
                                        "/file",
                                        -2L,
                                        0L,
                                        null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(
                        () ->
                                Resource.toResource(
                                        ResourceType.FILE,
                                        identifier,
                                        null,
                                        "/file",
                                        0L,
                                        -2L,
                                        null))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void testTypedConstructionRejectsNullAndWrongSuffixes() {
        for (ResourceType type : ResourceType.values()) {
            assertThatThrownBy(() -> type.validateName(null))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("Resource name must not be null.");
        }
        for (ResourceType type : new ResourceType[] {ResourceType.JAR, ResourceType.PY}) {
            for (String name : new String[] {"library", "library.bin", "library." + type.name()}) {
                Identifier identifier = Identifier.create("demo", name);
                assertThatThrownBy(
                                () ->
                                        Resource.toResource(
                                                type, identifier, null, "/file", 1L, 1L, null))
                        .isInstanceOf(IllegalArgumentException.class)
                        .hasMessageContaining(type.name() + " resource name must end with");
            }
        }
    }

    @Test
    public void testReadLocalResource() throws Exception {
        byte[] data = new byte[] {1, 2, 3, 4};
        java.nio.file.Path file = tempDir.resolve("resource.bin");
        Files.write(file, data);

        Resource resource =
                Resource.toResource(
                        ResourceType.FILE,
                        Identifier.create("default", "resource"),
                        null,
                        file.toUri().toASCIIString(),
                        data.length,
                        Files.getLastModifiedTime(file).toMillis(),
                        LocalFileIO.create());

        assertThat(resource.toBytes()).isEqualTo(data);
        try (SeekableInputStream in = resource.newInputStream()) {
            assertThat(in.read()).isEqualTo(1);
        }
    }

    @Test
    void testSelectedVersionKeepsItsFileAfterSerialization() throws Exception {
        Identifier id = Identifier.create("demo", "weights.bin");
        for (int number = 0; number < 2; number++) {
            String alias = number == 0 ? null : "stable";
            byte[] contents = new byte[] {(byte) number, 42};
            java.nio.file.Path file =
                    Files.write(tempDir.resolve("weights-" + number + ".bin"), contents);
            Resource resource =
                    Resource.toResource(
                            ResourceType.FILE,
                            id,
                            "weights",
                            file.toUri().toASCIIString(),
                            contents.length,
                            10L,
                            LocalFileIO.create());

            ResourceVersion original = new ResourceVersion(number, alias, resource);
            ResourceVersion version = InstantiationUtil.clone(original);
            assertThat(version).isEqualTo(original);
            assertThat(version.hashCode()).isEqualTo(original.hashCode());
            assertThat(version.identifier()).isEqualTo(id);
            assertThat(version.version()).isEqualTo(number);
            assertThat(version.alias().orElse(null)).isEqualTo(alias);
            assertThat(version.name()).isEqualTo(resource.name());
            assertThat(version.fullName()).isEqualTo(resource.fullName());
            assertThat(version.resourceType()).isEqualTo(ResourceType.FILE);
            assertThat(version.comment()).contains("weights");
            assertThat(version.uri()).isEqualTo(resource.uri());
            assertThat(version.size()).isEqualTo(contents.length);
            assertThat(version.lastModifiedTime()).isEqualTo(10L);
            assertThat(version.toBytes()).isEqualTo(contents);
            try (SeekableInputStream in = version.newInputStream()) {
                assertThat(in.read()).isEqualTo(number);
            }
        }
    }

    @Test
    void testVersionRequiresNonNegativeNumberAndFile() {
        Identifier id = Identifier.create("demo", "weights.bin");
        Resource file =
                Resource.toResource(ResourceType.FILE, id, null, "/weights.bin", 1L, 1L, null);
        assertThatThrownBy(() -> new ResourceVersion(-1, null, file))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("non-negative");
        assertThatThrownBy(() -> new ResourceVersion(0, null, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("requires an uploaded file");
    }

    @Test
    void testJsonSerializationExcludesFileIOAndInternalFields() {
        Identifier id = Identifier.create("demo", "weights.bin");
        Resource resource =
                Resource.toResource(
                        ResourceType.FILE,
                        id,
                        "weights",
                        "file:///weights.bin",
                        42L,
                        10L,
                        LocalFileIO.create());
        JsonNode resourceNode =
                JsonSerdeUtil.fromJson(JsonSerdeUtil.toJson(resource), JsonNode.class);
        assertThat(resourceNode.get("name").textValue()).isEqualTo("weights.bin");
        assertThat(resourceNode.get("fullName").textValue()).isEqualTo("demo.weights.bin");
        assertThat(resourceNode.get("comment").textValue()).isEqualTo("weights");
        assertThat(resourceNode.get("uri").textValue()).isEqualTo("file:///weights.bin");
        assertThat(resourceNode.get("size").longValue()).isEqualTo(42L);
        assertThat(resourceNode.get("lastModifiedTime").longValue()).isEqualTo(10L);
        assertThat(resourceNode.get("resourceType").textValue()).isEqualTo("file");
        assertThat(resourceNode.has("fileIO")).isFalse();
        assertThat(resourceNode.has("identifier")).isFalse();

        for (String alias : new String[] {null, "stable"}) {
            ResourceVersion version = new ResourceVersion(0, alias, resource);
            JsonNode versionNode =
                    JsonSerdeUtil.fromJson(JsonSerdeUtil.toJson(version), JsonNode.class);
            assertThat(versionNode.get("version").intValue()).isZero();
            if (alias == null) {
                assertThat(versionNode.get("alias").isNull()).isTrue();
            } else {
                assertThat(versionNode.get("alias").textValue()).isEqualTo(alias);
            }
            assertThat(versionNode.get("name").textValue()).isEqualTo("weights.bin");
            assertThat(versionNode.get("comment").textValue()).isEqualTo("weights");
            assertThat(versionNode.get("resourceType").textValue()).isEqualTo("file");
            assertThat(versionNode.has("fileIO")).isFalse();
            assertThat(versionNode.has("identifier")).isFalse();
            assertThat(versionNode.has("resource")).isFalse();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testResourceFromPath(boolean withScheme) throws Exception {
        String[] names = {"model v1", "model%20v1", "100%done", "same", "same#part", "中文+.bin"};
        String[] expectedEncodedNames = {
            "model%20v1",
            "model%2520v1",
            "100%25done",
            "same",
            "same%23part",
            "%E4%B8%AD%E6%96%87+.bin"
        };
        // Both names must exist with equal sizes to catch a silent read of the wrong file.
        for (int i = 0; i < names.length; i++) {
            Files.write(tempDir.resolve(names[i]), new byte[] {(byte) i, 42});
        }

        for (int i = 0; i < names.length; i++) {
            java.nio.file.Path file = tempDir.resolve(names[i]);
            Path path = withScheme ? new Path(file.toUri()) : new Path(file.toString());
            Resource resource =
                    Resource.fromPath(
                            ResourceType.FILE,
                            Identifier.create("demo", "weights.bin"),
                            null,
                            path,
                            2L,
                            0L,
                            LocalFileIO.create());
            assertThat(resource.toBytes()).as(names[i]).containsExactly(i, 42);
            assertThat(resource.uri()).matches("\\A\\p{ASCII}+\\z");
            URI actualUri = URI.create(resource.uri());
            URI expectedUri = path.toUri();
            String rawPath = actualUri.getRawPath();
            int lastSlash = rawPath.lastIndexOf('/');
            assertThat(lastSlash).isGreaterThanOrEqualTo(0);
            assertThat(rawPath.substring(lastSlash + 1)).isEqualTo(expectedEncodedNames[i]);
            assertThat(actualUri.getScheme()).isEqualTo(expectedUri.getScheme());
            assertThat(actualUri.getAuthority()).isEqualTo(expectedUri.getAuthority());
            assertThat(actualUri.getPath()).isEqualTo(expectedUri.getPath());
            assertThat(actualUri.getRawQuery()).isNull();
            assertThat(actualUri.getRawFragment()).isNull();
            ResourceVersion version =
                    InstantiationUtil.clone(new ResourceVersion(i, null, resource));
            assertThat(version.toBytes()).as(names[i]).containsExactly(i, 42);
        }
    }

    @Test
    void testNonAsciiObjectKeysStayDistinctWhenRead() {
        Map<String, byte[]> objects = new HashMap<>();
        objects.put("/cafe\u0301", "nfd-cafe".getBytes(StandardCharsets.UTF_8));
        objects.put("/caf\u00e9", "nfc-cafe".getBytes(StandardCharsets.UTF_8));
        FileIO keyDistinguishingFileIO =
                fileIO(
                        path -> {
                            byte[] bytes = objects.get(path.toUri().getPath());
                            if (bytes == null) {
                                throw new IOException("Missing key: " + path.toUri().getRawPath());
                            }
                            return new ByteArraySeekableStream(bytes);
                        });

        Identifier id = Identifier.create("demo", "weights.bin");
        String[][] cases = {
            {"s3://bucket/cafe\u0301", "s3://bucket/cafe%CC%81", "nfd-cafe"},
            {"s3://bucket/caf\u00e9", "s3://bucket/caf%C3%A9", "nfc-cafe"}
        };
        for (String[] entry : cases) {
            byte[] expectedBytes = entry[2].getBytes(StandardCharsets.UTF_8);
            for (Resource resource :
                    new Resource[] {
                        Resource.fromPath(
                                ResourceType.FILE,
                                id,
                                null,
                                new Path(entry[0]),
                                expectedBytes.length,
                                0L,
                                keyDistinguishingFileIO),
                        Resource.toResource(
                                ResourceType.FILE,
                                id,
                                null,
                                entry[0],
                                expectedBytes.length,
                                0L,
                                keyDistinguishingFileIO)
                    }) {
                assertThat(resource.uri()).isEqualTo(entry[1]);
                assertThat(resource.toBytes()).isEqualTo(expectedBytes);
            }
        }
    }

    @Test
    public void testResourceWithoutFileIOCannotRead() {
        Resource resource =
                Resource.toResource(
                        ResourceType.FILE,
                        Identifier.create("demo", "weights.bin"),
                        "weights",
                        "/weights.bin",
                        42L,
                        10L,
                        null);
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
    void testEncodedUrisAreNotDoubleEncoded() {
        AtomicReference<Path> openedPath = new AtomicReference<>();
        FileIO recordingFileIO =
                fileIO(
                        path -> {
                            openedPath.set(path);
                            return new ByteArraySeekableStream(
                                    "ok".getBytes(StandardCharsets.UTF_8));
                        });
        String[][] cases = {
            {"dir/my%20file.bin", "dir/my file.bin"},
            {"s3://bucket/dir/my%20file.bin", "/dir/my file.bin"},
            {"s3://bucket/dir/my%2520file.bin", "/dir/my%20file.bin"},
            {"x://bucket/my%20file.bin", "/my file.bin"},
            {"file:///tmp/query%3Fpart", "/tmp/query?part"},
            {"file:///C:/tmp/percent%2520.bin", "/C:/tmp/percent%20.bin"},
            {"oss://bucket/dir/with%20space%231%3Fv=2.bin", "/dir/with space#1?v=2.bin"}
        };
        for (String[] spec : cases) {
            Resource resource =
                    Resource.toResource(
                            ResourceType.FILE,
                            Identifier.create("demo", "weights.bin"),
                            null,
                            spec[0],
                            2L,
                            0L,
                            recordingFileIO);
            assertThat(resource.toBytes()).isEqualTo("ok".getBytes(StandardCharsets.UTF_8));
            assertThat(openedPath.get().toUri().getPath()).isEqualTo(spec[1]);
            assertThat(openedPath.get().toUri().toString()).isEqualTo(spec[0]);
        }
    }

    @Test
    void testToBytesSizeLimitsAndStreamLifecycle() throws Exception {
        Identifier id = Identifier.create("demo", "weights.bin");
        byte[] payload = "0123456789".getBytes(StandardCharsets.UTF_8);
        AtomicInteger openCount = new AtomicInteger();
        AtomicInteger closeCount = new AtomicInteger();
        FileIO trackingFileIO =
                fileIO(
                        path -> {
                            openCount.incrementAndGet();
                            return new ByteArraySeekableStream(payload) {
                                @Override
                                public void close() throws IOException {
                                    closeCount.incrementAndGet();
                                    super.close();
                                }
                            };
                        });

        for (long oversized : new long[] {Integer.MAX_VALUE - 7L, Long.MAX_VALUE}) {
            openCount.set(0);
            closeCount.set(0);
            Resource large =
                    Resource.toResource(
                            ResourceType.FILE,
                            id,
                            null,
                            "/large.bin",
                            oversized,
                            0L,
                            trackingFileIO);
            assertThatThrownBy(large::toBytes)
                    .isInstanceOf(RuntimeException.class)
                    .hasCauseInstanceOf(IOException.class)
                    .hasMessageContaining("newInputStream()");
            assertThat(openCount.get()).isZero();

            try (SeekableInputStream in = large.newInputStream()) {
                byte[] buf = new byte[payload.length];
                assertThat(in.read(buf)).isEqualTo(payload.length);
                assertThat(buf).isEqualTo(payload);
            }
            assertThat(openCount.get()).isEqualTo(1);
            assertThat(closeCount.get()).isEqualTo(1);

            Resource withoutFileIO =
                    Resource.toResource(
                            ResourceType.FILE, id, null, "/large.bin", oversized, 0L, null);
            assertThatThrownBy(withoutFileIO::toBytes)
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("has no FileIO");
        }

        for (long declaredSize : new long[] {-1L, 2L, Integer.MAX_VALUE - 8L}) {
            openCount.set(0);
            closeCount.set(0);
            Resource resource =
                    Resource.toResource(
                            ResourceType.FILE,
                            id,
                            null,
                            "/weights.bin",
                            declaredSize,
                            0L,
                            trackingFileIO);
            assertThat(resource.toBytes()).isEqualTo(payload);
            assertThat(openCount.get()).isEqualTo(1);
            assertThat(closeCount.get()).isEqualTo(1);
        }
    }

    @Test
    void testToBytesPreservesReadExceptionAndSuppressesCloseException() {
        Identifier id = Identifier.create("demo", "broken.bin");
        IOException readFailure = new IOException("read failed");
        IOException closeFailure = new IOException("close failed");
        AtomicInteger closeCount = new AtomicInteger();
        FileIO failingFileIO =
                fileIO(
                        path ->
                                SeekableInputStream.wrap(
                                        new InputStream() {
                                            @Override
                                            public int read() throws IOException {
                                                throw readFailure;
                                            }

                                            @Override
                                            public void close() throws IOException {
                                                closeCount.incrementAndGet();
                                                throw closeFailure;
                                            }
                                        }));

        Resource resource =
                Resource.toResource(
                        ResourceType.FILE, id, null, "/broken.bin", 10L, 0L, failingFileIO);
        assertThatThrownBy(resource::toBytes)
                .isInstanceOf(RuntimeException.class)
                .hasCause(readFailure)
                .satisfies(
                        thrown ->
                                assertThat(thrown.getCause().getSuppressed())
                                        .containsExactly(closeFailure));
        assertThat(closeCount.get()).isEqualTo(1);
    }

    @Test
    void testFileUriAuthorityValidation() throws Exception {
        byte[] data = "local-contents".getBytes(StandardCharsets.UTF_8);
        java.nio.file.Path file = tempDir.resolve("coincident%20.bin");
        Files.write(file, data);
        String rawPath = file.toUri().getRawPath();
        Identifier id = Identifier.create("demo", "weights.bin");
        assertThatThrownBy(
                        () ->
                                Resource.toResource(
                                        ResourceType.FILE,
                                        id,
                                        null,
                                        "file://archive.example" + rawPath,
                                        data.length,
                                        0L,
                                        LocalFileIO.create()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Unsupported authority");
        ResolvingFileIO resolving = new ResolvingFileIO();
        resolving.configure(CatalogContext.create(new Options()));
        for (FileIO io : new FileIO[] {LocalFileIO.create(), resolving}) {
            Resource localhost =
                    Resource.toResource(
                            ResourceType.FILE,
                            id,
                            null,
                            "file://localhost" + rawPath,
                            data.length,
                            0L,
                            io);
            assertThat(localhost.uri()).isEqualTo("file://localhost" + rawPath);
            assertThat(localhost.toBytes()).isEqualTo(data);
        }
    }

    private static FileIO fileIO(IOFunction<Path, SeekableInputStream> opener) {
        return new LocalFileIO() {
            @Override
            public SeekableInputStream newInputStream(Path path) throws IOException {
                return opener.apply(path);
            }
        };
    }
}
