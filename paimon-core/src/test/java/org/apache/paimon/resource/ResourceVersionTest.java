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
import org.apache.paimon.fs.cache.CachingFileIO;
import org.apache.paimon.fs.cache.CachingSeekableInputStream;
import org.apache.paimon.fs.cache.LocalMemoryCacheManager;
import org.apache.paimon.fs.hadoop.HadoopFileIO;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.options.Options;
import org.apache.paimon.utils.FileType;
import org.apache.paimon.utils.IOFunction;
import org.apache.paimon.utils.IOUtils;
import org.apache.paimon.utils.InstantiationUtil;
import org.apache.paimon.utils.JsonSerdeUtil;

import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.databind.JsonNode;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.databind.node.ObjectNode;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.LocalFileSystem;
import org.apache.hadoop.fs.RawLocalFileSystem;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayInputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Tests for {@link ResourceVersion}. */
class ResourceVersionTest {

    private static final Identifier ID = Identifier.create("demo", "weights.bin");
    private static final Resource RESOURCE = new Resource(ID, ResourceType.FILE, "weights");
    private static final ResourceFileSpec FILE =
            new ResourceFileSpec("file:///weights.bin", 42L, 10L);

    @TempDir java.nio.file.Path tempDir;

    @Test
    void testResourceAndFileAreIndependent() throws Exception {
        for (ResourceType type : ResourceType.values()) {
            Resource resource = new Resource(Identifier.create("demo", "library"), type, null);
            assertThat(InstantiationUtil.clone(resource)).isEqualTo(resource);

            ResourceFileSpec spec = new ResourceFileSpec("/uploads/42", -1L, -1L);
            ResourceVersion version = new ResourceVersion(resource, 0, null, spec, null);
            assertThat(version).isNotInstanceOf(Resource.class);
            assertThat(version.resource()).isSameAs(resource);
            assertThat(version.fileSpec()).isSameAs(spec);
            assertThat(version.version()).isZero();
            assertThat(version.alias()).isEmpty();
            assertThat(InstantiationUtil.clone(version)).isEqualTo(version);
        }
    }

    @Test
    void testSelectedVersionsKeepTheirFilesAfterSerialization() throws Exception {
        byte[] first = {1, 2, 3, 4};
        byte[] second = {4, 3, 2, 1};
        java.nio.file.Path a = Files.write(tempDir.resolve("first"), first);
        java.nio.file.Path b = Files.write(tempDir.resolve("second"), second);
        LocalFileIO io = LocalFileIO.create();
        ResourceFileSpec firstSpec =
                new ResourceFileSpec(
                        a.toUri().toString(),
                        first.length,
                        Files.getLastModifiedTime(a).toMillis());
        ResourceFileSpec secondSpec = ResourceFileSpec.fromPath(new Path(b.toUri()), 4L, 10L);
        // The same alias was resolved before and after it moved to version 1.
        ResourceVersion v0 = new ResourceVersion(RESOURCE, 0, "stable", firstSpec, io);
        ResourceVersion v1 = new ResourceVersion(RESOURCE, 1, "stable", secondSpec, io);
        ResourceVersion[] versions = InstantiationUtil.clone(new ResourceVersion[] {v0, v1});

        assertThat(versions).containsExactly(v0, v1);
        assertThat(versions[0].resource()).isSameAs(versions[1].resource()).isEqualTo(RESOURCE);
        assertThat(versions[0].version()).isZero();
        assertThat(versions[0].alias()).contains("stable");
        assertThat(versions[0].fileSpec()).isEqualTo(firstSpec);
        assertThat(versions[1].version()).isEqualTo(1);
        assertThat(versions[1].alias()).contains("stable");
        assertThat(versions[1].fileSpec()).isEqualTo(secondSpec);

        assertThat(versions[0].toBytes()).isEqualTo(first);
        assertThat(versions[1].toBytes()).isEqualTo(second);
        try (SeekableInputStream in0 = versions[0].newInputStream();
                SeekableInputStream in1 = versions[1].newInputStream()) {
            assertThat(IOUtils.readFully(in0, false)).isEqualTo(first);
            assertThat(IOUtils.readFully(in1, false)).isEqualTo(second);
        }
        assertThat(versions[0].toBytes()).isEqualTo(first);
    }

    @Test
    void testVersionRequiresResourceNonNegativeNumberAndFile() {
        assertThatThrownBy(() -> new ResourceVersion(null, 0, null, FILE, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Resource must not be null");
        assertThatThrownBy(() -> new ResourceVersion(RESOURCE, -1, null, FILE, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("non-negative");
        assertThatThrownBy(() -> new ResourceVersion(RESOURCE, 0, null, null, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("requires an uploaded file");
    }

    @Test
    void testVersionEqualityIgnoresOnlyFileIO() throws Exception {
        ResourceVersion base = new ResourceVersion(RESOURCE, 1, "a", FILE, LocalFileIO.create());
        ResourceVersion same =
                new ResourceVersion(
                        new Resource(ID, ResourceType.FILE, "weights"),
                        1,
                        "a",
                        ResourceFileSpec.fromPath(new Path(FILE.uri()), 42L, 10L),
                        null);
        Set<ResourceVersion> versions = new HashSet<>();
        versions.add(base);
        for (ResourceVersion copy : new ResourceVersion[] {same, InstantiationUtil.clone(base)}) {
            assertThat(copy).isEqualTo(base);
            assertThat(base).isEqualTo(copy);
            assertThat(copy.hashCode()).isEqualTo(base.hashCode());
            assertThat(versions.add(copy)).isFalse();
        }

        Resource otherId =
                new Resource(
                        Identifier.create("other", "weights.bin"), ResourceType.FILE, "weights");
        Resource otherType = new Resource(ID, ResourceType.ARCHIVE, "weights");
        Resource otherComment = new Resource(ID, ResourceType.FILE, null);
        ResourceFileSpec otherUri = new ResourceFileSpec("file:///other", 42L, 10L);
        ResourceFileSpec otherSize = new ResourceFileSpec(FILE.uri(), 43L, 10L);
        ResourceFileSpec otherTime = new ResourceFileSpec(FILE.uri(), 42L, 11L);
        for (ResourceVersion other :
                new ResourceVersion[] {
                    new ResourceVersion(otherId, 1, "a", FILE, null),
                    new ResourceVersion(otherType, 1, "a", FILE, null),
                    new ResourceVersion(otherComment, 1, "a", FILE, null),
                    new ResourceVersion(RESOURCE, 2, "a", FILE, null),
                    new ResourceVersion(RESOURCE, 1, null, FILE, null),
                    new ResourceVersion(RESOURCE, 1, "a", otherUri, null),
                    new ResourceVersion(RESOURCE, 1, "a", otherSize, null),
                    new ResourceVersion(RESOURCE, 1, "a", otherTime, null)
                }) {
            assertThat(same).isNotEqualTo(other);
            assertThat(other).isNotEqualTo(same);
            assertThat(versions.add(other)).isTrue();
        }
    }

    @Test
    void testFlatJsonSharesOnlyLogicalFields() {
        ObjectNode logical =
                JsonSerdeUtil.fromJson(JsonSerdeUtil.toJson(RESOURCE), ObjectNode.class);
        assertThat(logical.fieldNames())
                .toIterable()
                .containsExactlyInAnyOrder("identifier", "resourceType", "comment");
        assertThat(logical.get("identifier"))
                .isEqualTo(JsonSerdeUtil.fromJson(JsonSerdeUtil.toJson(ID), JsonNode.class));
        assertThat(logical.get("resourceType").textValue()).isEqualTo("file");
        assertThat(logical.get("comment").textValue()).isEqualTo("weights");

        for (int number : new int[] {0, 7}) {
            String alias = number == 0 ? null : "stable";
            ResourceVersion version =
                    new ResourceVersion(RESOURCE, number, alias, FILE, LocalFileIO.create());
            ObjectNode expected = logical.deepCopy();
            expected.put("version", number);
            expected.put("alias", alias);
            expected.put("uri", "file:///weights.bin");
            expected.put("size", 42);
            expected.put("lastModifiedTime", 10);
            assertThat(JsonSerdeUtil.fromJson(JsonSerdeUtil.toJson(version), JsonNode.class))
                    .isEqualTo(expected);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void testVersionFromPath(boolean withScheme) throws Exception {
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
            ResourceFileSpec spec = ResourceFileSpec.fromPath(path, 2L, 0L);
            ResourceVersion original =
                    new ResourceVersion(RESOURCE, i, null, spec, LocalFileIO.create());
            assertThat(original.toBytes()).as(names[i]).containsExactly(i, 42);
            assertThat(spec.uri()).matches("\\A\\p{ASCII}+\\z");
            URI actualUri = URI.create(spec.uri());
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
            ResourceVersion version = InstantiationUtil.clone(original);
            assertThat(version.toBytes()).as(names[i]).containsExactly(i, 42);
        }
    }

    @Test
    void testNonAsciiObjectKeysStayDistinctWhenRead() throws IOException {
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

        String[][] cases = {
            {"s3://bucket/cafe\u0301", "s3://bucket/cafe%CC%81", "nfd-cafe"},
            {"s3://bucket/caf\u00e9", "s3://bucket/caf%C3%A9", "nfc-cafe"}
        };
        for (String[] entry : cases) {
            byte[] expectedBytes = entry[2].getBytes(StandardCharsets.UTF_8);
            for (ResourceFileSpec spec :
                    new ResourceFileSpec[] {
                        ResourceFileSpec.fromPath(new Path(entry[0]), expectedBytes.length, 0L),
                        new ResourceFileSpec(entry[0], expectedBytes.length, 0L)
                    }) {
                ResourceVersion version =
                        new ResourceVersion(RESOURCE, 0, null, spec, keyDistinguishingFileIO);
                assertThat(spec.uri()).isEqualTo(entry[1]);
                assertThat(version.toBytes()).isEqualTo(expectedBytes);
            }
        }
    }

    @Test
    void testMissingFileIOAllowsOnlyMetadataAccess() {
        ResourceVersion version = new ResourceVersion(RESOURCE, 1, null, FILE, null);
        assertThat(version.fileSpec().uri()).isEqualTo("file:///weights.bin");
        assertThat(version.fileSpec().size()).isEqualTo(42L);
        assertThatThrownBy(version::toBytes)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("has no FileIO");
        assertThatThrownBy(version::newInputStream)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("has no FileIO");
    }

    @Test
    void testEncodedUrisAreNotDoubleEncoded() throws IOException {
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
            {"s3://bucket/a%2F%2Fb/%2E", "/a//b/."},
            {"file:///tmp/query%3Fpart", "/tmp/query?part"},
            {"file:///C:/tmp/percent%2520.bin", "/C:/tmp/percent%20.bin"},
            {"oss://bucket/dir/with%20space%231%3Fv=2.bin", "/dir/with space#1?v=2.bin"}
        };
        for (String[] spec : cases) {
            ResourceVersion version = version(spec[0], 2L, recordingFileIO);
            assertThat(version.toBytes()).isEqualTo("ok".getBytes(StandardCharsets.UTF_8));
            assertThat(openedPath.get().toUri().getPath()).isEqualTo(spec[1]);
            assertThat(openedPath.get().toUri().toString()).isEqualTo(spec[0]);
        }
    }

    @Test
    void testToBytesSizeLimitsAndStreamLifecycle() throws Exception {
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
            ResourceVersion large = version("/large.bin", oversized, trackingFileIO);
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

            ResourceVersion withoutFileIO = version("/large.bin", oversized, null);
            assertThatThrownBy(withoutFileIO::toBytes)
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("has no FileIO");
        }

        for (long declaredSize : new long[] {-1L, 2L, Integer.MAX_VALUE - 8L}) {
            openCount.set(0);
            closeCount.set(0);
            ResourceVersion version = version("/weights.bin", declaredSize, trackingFileIO);
            assertThat(version.toBytes()).isEqualTo(payload);
            assertThat(openCount.get()).isEqualTo(1);
            assertThat(closeCount.get()).isEqualTo(1);
        }
    }

    @Test
    void testToBytesPreservesReadExceptionAndSuppressesCloseException() throws IOException {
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

        ResourceVersion version = version("/broken.bin", 10L, failingFileIO);
        assertThatThrownBy(version::toBytes)
                .isInstanceOf(RuntimeException.class)
                .hasCause(readFailure)
                .satisfies(
                        thrown ->
                                assertThat(thrown.getCause().getSuppressed())
                                        .containsExactly(closeFailure));
        assertThat(closeCount.get()).isEqualTo(1);
    }

    @Test
    void testShortReadsAcrossBufferBoundary() throws IOException {
        byte[] payload = new byte[4096 + 17];
        for (int i = 0; i < payload.length; i++) {
            payload[i] = (byte) i;
        }
        FileIO io =
                fileIO(
                        path ->
                                SeekableInputStream.wrap(
                                        new ByteArrayInputStream(payload) {
                                            @Override
                                            public int read(byte[] b, int off, int len) {
                                                return super.read(b, off, Math.min(len, 37));
                                            }
                                        }));
        for (long size : new long[] {-1L, 2L, payload.length}) {
            assertThat(version("s3://bucket/short", size, io).toBytes()).isEqualTo(payload);
        }
    }

    @Test
    void testOpeningFailure() throws IOException {
        IOException failure = new IOException("open failed");
        FileIO io =
                fileIO(
                        path -> {
                            throw failure;
                        });
        ResourceVersion version = version("s3://bucket/missing", -1L, io);
        assertThatThrownBy(version::newInputStream).isSameAs(failure);
        assertThatThrownBy(version::toBytes).isInstanceOf(RuntimeException.class).hasCause(failure);
    }

    @Test
    void testCloseFailureAfterSuccessfulRead() throws IOException {
        IOException failure = new IOException("close failed");
        AtomicInteger closes = new AtomicInteger();
        FileIO io =
                fileIO(
                        path ->
                                new ByteArraySeekableStream(new byte[] {1}) {
                                    @Override
                                    public void close() throws IOException {
                                        closes.incrementAndGet();
                                        throw failure;
                                    }
                                });
        assertThatThrownBy(() -> version("/file", 1L, io).toBytes())
                .isInstanceOf(RuntimeException.class)
                .hasCause(failure);
        assertThat(closes.get()).isEqualTo(1);
    }

    @Test
    void testNormalizationCannotOpenAnotherObject() throws IOException {
        Map<String, byte[]> objects = new HashMap<>();
        objects.put("/models//v1", new byte[] {1, 42});
        objects.put("/models/v1", new byte[] {2, 42});
        AtomicInteger opens = new AtomicInteger();
        FileIO io =
                fileIO(
                        path -> {
                            opens.incrementAndGet();
                            return new ByteArraySeekableStream(
                                    objects.get(path.toUri().getRawPath()));
                        });

        for (String key : new String[] {"/models//v1", "/models/./v1", "/models/old/../v1"}) {
            assertThatThrownBy(() -> version("s3://bucket" + key, 2L, io).toBytes())
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("normalization");
        }
        assertThat(opens.get()).isZero();
        assertThat(version("s3://bucket/models/v1", 2L, io).toBytes()).containsExactly(2, 42);
        assertThat(opens.get()).isEqualTo(1);
    }

    @Test
    void testFileSchemeAndAuthorityOnlyChangeWhenOpening() throws Exception {
        byte[] data = {1, 2};
        java.nio.file.Path file = Files.write(tempDir.resolve("coincident%20.bin"), data);
        String rawPath = file.toUri().getRawPath();
        LocalFileIO local = LocalFileIO.create();
        assertThatThrownBy(() -> version("file://archive.example" + rawPath, 2L, local))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Unsupported authority");

        ResolvingFileIO resolving = new ResolvingFileIO();
        resolving.configure(CatalogContext.create(new Options()));
        FileIO recording =
                fileIO(
                        path -> {
                            assertThat(path.toUri().getScheme()).isEqualTo("file");
                            assertThat(path.toUri().getRawAuthority()).isNull();
                            assertThat(path.toUri().getRawPath()).isEqualTo(rawPath);
                            return local.newInputStream(path);
                        });
        for (String prefix :
                new String[] {
                    "file://",
                    "FILE://",
                    "File://",
                    "file://localhost",
                    "FILE://localhost",
                    "FILE://LoCaLhOsT"
                }) {
            String uri = prefix + rawPath;
            for (FileIO io : new FileIO[] {local, resolving, recording}) {
                ResourceVersion version = version(uri, data.length, io);
                assertThat(version.toBytes()).isEqualTo(data);
                assertThat(version.fileSpec().uri()).isEqualTo(uri);
            }
        }
    }

    @Test
    void testOpeningRechecksFileAuthority() throws IOException {
        // Java deserialization can bypass the constructor of a file spec.
        ResourceFileSpec spec = mock(ResourceFileSpec.class);
        when(spec.uri()).thenReturn("file://localho%C5%BFt/private-marker");
        FileIO io = mock(FileIO.class);
        ResourceVersion version = new ResourceVersion(RESOURCE, 0, null, spec, io);
        assertThatThrownBy(version::newInputStream)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Unsupported authority in resource file URI.");
        assertThatThrownBy(version::toBytes)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Unsupported authority in resource file URI.");
        verify(io, never()).newInputStream(any(Path.class));
    }

    @Test
    void testMalformedEscapesCannotReadReplacementCharacterFile() throws IOException {
        String prefix = tempDir.resolve("key-").toUri().getRawPath();
        Files.write(tempDir.resolve("key-\uFFFD"), new byte[] {1, 42});
        Files.write(tempDir.resolve("key-%FF"), new byte[] {2, 42});
        Files.write(tempDir.resolve("key-中"), new byte[] {3, 42});

        LocalFileIO local = LocalFileIO.create();
        ResolvingFileIO resolving = new ResolvingFileIO();
        resolving.configure(CatalogContext.create(new Options()));
        FileIO cached = new CachingFileIO(local, null, EnumSet.of(FileType.META));
        // An explicitly supplied LocalFileIO also decodes the path of a non-file URI.
        assertThatThrownBy(() -> version("s3://bucket" + prefix + "%FF", 2L, local).toBytes())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Local resource path contains invalid UTF-8.");
        for (FileIO io : new FileIO[] {local, resolving, cached}) {
            assertInvalidLocalPath(version(prefix + "%FF", 2L, io));
            assertThatThrownBy(() -> version("file://" + prefix + "%FF", 2L, io).toBytes())
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("Local resource path contains invalid UTF-8.");
            for (String path : new String[] {prefix, "file://" + prefix}) {
                assertThat(version(path + "%EF%BF%BD", 2L, io).toBytes()).containsExactly(1, 42);
                assertThat(version(path + "%25FF", 2L, io).toBytes()).containsExactly(2, 42);
                assertThat(version(path + "%E4%B8%AD", 2L, io).toBytes()).containsExactly(3, 42);
            }
        }
    }

    private static void assertInvalidLocalPath(ResourceVersion invalid) {
        assertThatThrownBy(invalid::newInputStream)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Local resource path contains invalid UTF-8.");
        assertThatThrownBy(invalid::toBytes)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Local resource path contains invalid UTF-8.");
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 2})
    void testHadoopLocalPathsWithMemoryCache(int layers) throws Exception {
        Files.write(tempDir.resolve("key-\uFFFD"), new byte[] {1, 42});
        Files.write(tempDir.resolve("key-%FF"), new byte[] {2, 42});
        String prefix = tempDir.resolve("key-").toUri().getRawPath();
        FileIO reader = hadoopFileIO("file:///");
        for (int i = 0; i < layers; i++) {
            reader =
                    new CachingFileIO(
                            reader,
                            new LocalMemoryCacheManager(1024, 64),
                            EnumSet.of(FileType.DATA));
        }

        try (FileIO io = reader) {
            ResourceVersion invalid = version(prefix + "%FF", 2L, io);
            assertInvalidLocalPath(invalid);
            ResourceVersion replacement = version(prefix + "%EF%BF%BD", 2L, io);
            try (SeekableInputStream in = replacement.newInputStream()) {
                assertThat(in instanceof CachingSeekableInputStream).isEqualTo(layers > 0);
                assertThat(IOUtils.readFully(in, false)).containsExactly(1, 42);
            }
            ResourceVersion literal = version(prefix + "%25FF", 2L, io);
            assertThat(literal.toBytes()).containsExactly(2, 42);
            assertInvalidLocalPath(invalid);
            assertInvalidLocalPath(InstantiationUtil.clone(invalid));
            assertThat(InstantiationUtil.clone(replacement).toBytes()).containsExactly(1, 42);
            assertThat(InstantiationUtil.clone(literal).toBytes()).containsExactly(2, 42);
        }
    }

    @Test
    void testValidEscapesWithDirectlySuppliedHadoopFileSystem() throws IOException {
        java.nio.file.Path file = Files.write(tempDir.resolve("key-%FF"), new byte[] {2, 42});
        HadoopFileIO io = new HadoopFileIO(new Path("/"));
        try (RawLocalFileSystem fs = new RawLocalFileSystem()) {
            fs.initialize(URI.create("file:///"), new Configuration(false));
            io.setFileSystem(fs);
            assertThat(version(file.toUri().getRawPath(), 2L, io).toBytes()).containsExactly(2, 42);
        }
    }

    @Test
    void testHadoopDefaultFileSystemCheckedBeforeOpen() throws IOException {
        FileSystem fs = mock(FileSystem.class);
        HadoopFileIO local = hadoopFileIO("file:///");
        local.setFileSystem(fs);
        assertInvalidLocalPath(version("/%FF", 2L, local));
        verify(fs, never()).open(any(org.apache.hadoop.fs.Path.class));

        HadoopFileIO raw = hadoopFileIO("memory:///");
        raw.setFileSystem(fs);
        IOException opened = new IOException("raw file system reached");
        when(fs.open(any(org.apache.hadoop.fs.Path.class)))
                .thenAnswer(
                        call -> {
                            org.apache.hadoop.fs.Path path = call.getArgument(0);
                            assertThat(path.toUri().getRawPath()).isEqualTo("/%FF");
                            throw opened;
                        });
        assertThatThrownBy(version("/%FF", 2L, raw)::newInputStream).isSameAs(opened);
    }

    private static HadoopFileIO hadoopFileIO(String defaultFS) {
        Configuration conf = new Configuration(false);
        conf.set("fs.defaultFS", defaultFS);
        conf.set("fs.file.impl", LocalFileSystem.class.getName());
        conf.setBoolean("fs.file.impl.disable.cache", true);
        HadoopFileIO io = new HadoopFileIO(new Path("/"));
        io.configure(CatalogContext.create(new Options(), conf));
        return io;
    }

    @Test
    void testInheritedAndOverriddenLocalDecoding() throws IOException {
        String uri = tempDir.resolve("key-").toUri().getRawPath() + "%FF";
        assertInvalidLocalPath(version(uri, 2L, new LocalFileIO() {}));

        java.nio.file.Path literal = Files.write(tempDir.resolve("key-%FF"), new byte[] {2, 42});
        LocalFileIO raw =
                new LocalFileIO() {
                    @Override
                    public File toFile(Path path) {
                        assertThat(path.toUri().getRawPath()).isEqualTo(uri);
                        return literal.toFile();
                    }
                };
        assertThat(version(uri, 2L, raw).toBytes()).containsExactly(2, 42);
    }

    @Test
    void testRawByteKeysOnOtherBackends() throws IOException {
        FileIO io =
                fileIO(
                        path -> {
                            assertThat(path.toUri().getRawPath()).isEqualTo("/%FF");
                            return new ByteArraySeekableStream(new byte[] {4, 42});
                        });
        FileIO custom =
                new LocalFileIO() {
                    @Override
                    public SeekableInputStream newInputStream(Path path) throws IOException {
                        return io.newInputStream(path);
                    }
                };
        for (String uri : new String[] {"/%FF", "s3://bucket/%FF"}) {
            assertThat(version(uri, 2L, io).toBytes()).containsExactly(4, 42);
            assertThat(version(uri, 2L, custom).toBytes()).containsExactly(4, 42);
        }
    }

    private static ResourceVersion version(String uri, long size, FileIO io) {
        return new ResourceVersion(RESOURCE, 0, null, new ResourceFileSpec(uri, size, 0L), io);
    }

    private static FileIO fileIO(IOFunction<Path, SeekableInputStream> opener) throws IOException {
        FileIO io = mock(FileIO.class);
        when(io.newInputStream(any(Path.class)))
                .thenAnswer(call -> opener.apply(call.getArgument(0)));
        return io;
    }
}
