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

import org.apache.paimon.fs.Path;
import org.apache.paimon.utils.JsonSerdeUtil;

import org.junit.jupiter.api.Test;

import java.io.UncheckedIOException;
import java.net.URI;
import java.util.Locale;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link ResourceFileSpec}. */
class ResourceFileSpecTest {

    @Test
    void testFileMetadataRoundTrip() {
        for (ResourceFileSpec spec :
                new ResourceFileSpec[] {
                    new ResourceFileSpec("file:///weights.bin", -1L, -1L),
                    new ResourceFileSpec("file://localhost/local/path", 1L, 2L),
                    new ResourceFileSpec("s3://bucket/model%20v1", 1L, 2L),
                    ResourceFileSpec.fromPath(new Path("model%20v1"), 1L, 2L),
                    new ResourceFileSpec("relative/path", 1L, 2L),
                    new ResourceFileSpec("/empty", 0L, 0L),
                    new ResourceFileSpec("/large", Long.MAX_VALUE, 1234567890000L)
                }) {
            ResourceFileSpec copy =
                    JsonSerdeUtil.fromJson(JsonSerdeUtil.toJson(spec), ResourceFileSpec.class);
            assertThat(copy).isEqualTo(spec);
            assertThat(copy.hashCode()).isEqualTo(spec.hashCode());
            assertThat(copy.uri()).isEqualTo(spec.uri());
            assertThat(copy.size()).isEqualTo(spec.size());
            assertThat(copy.lastModifiedTime()).isEqualTo(spec.lastModifiedTime());
        }
        ResourceFileSpec base = new ResourceFileSpec("/a", 10L, 20L);
        assertThat(base).isNotEqualTo(new ResourceFileSpec("/b", 10L, 20L));
        assertThat(base).isNotEqualTo(new ResourceFileSpec("/a", 11L, 20L));
        assertThat(base).isNotEqualTo(new ResourceFileSpec("/a", 10L, 21L));
    }

    @Test
    void testFromPath() {
        for (String prefix : new String[] {"", "/dir/", "file:///dir/", "oss://bucket/"}) {
            Path path = new Path(prefix + "model%20 v1#?");
            assertThat(ResourceFileSpec.fromPath(path, 1L, 2L))
                    .isEqualTo(new ResourceFileSpec(prefix + "model%2520%20v1%23%3F", 1L, 2L));
        }
        assertThat(ResourceFileSpec.fromPath(new Path("file://localhost/local/path"), 1L, 2L))
                .isEqualTo(new ResourceFileSpec("file://localhost/local/path", 1L, 2L));
        assertThatThrownBy(() -> ResourceFileSpec.fromPath(null, 0L, 0L))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void testFromPathPreservesRelativePathsWithColons() {
        URI base = URI.create("file:/root/");
        for (String name :
                new String[] {"file:/weights", "tag-demo:old", "tag%3Aold", "dir/tag:old"}) {
            URI target = URI.create("file:/root/" + name);
            Path path = new Path(base.relativize(target));
            ResourceFileSpec spec = ResourceFileSpec.fromPath(path, 1L, 2L);

            URI restored = new Path(URI.create(spec.uri())).toUri();
            assertThat(restored.getScheme()).isNull();
            assertThat(base.resolve(restored)).isEqualTo(target);
        }
    }

    @Test
    void testNonAsciiEncodingPreservesOriginalCodePoints() {
        String[][] cases = {
            {"cafe\u0301", "cafe%CC%81"},
            {"caf\u00e9", "caf%C3%A9"},
            {"\u1FEF", "%E1%BF%AF"},
            {"\uD83D\uDE00", "%F0%9F%98%80"},
            {"\uD840\uDC00", "%F0%A0%80%80"}
        };
        for (String prefix : new String[] {"", "/dir/", "file:///dir/", "s3://bucket/"}) {
            for (String[] entry : cases) {
                String rawUri = prefix + entry[0];
                String expectedUri = prefix + entry[1];
                ResourceFileSpec fromString = new ResourceFileSpec(rawUri, 1L, 2L);
                ResourceFileSpec fromPath = ResourceFileSpec.fromPath(new Path(rawUri), 1L, 2L);
                ResourceFileSpec fromRawJson =
                        JsonSerdeUtil.fromJson(specJson(rawUri, 1L, 2L), ResourceFileSpec.class);
                ResourceFileSpec roundTrip =
                        JsonSerdeUtil.fromJson(
                                JsonSerdeUtil.toJson(fromPath), ResourceFileSpec.class);

                assertThat(fromString.uri()).isEqualTo(expectedUri);
                assertThat(fromPath).isEqualTo(fromString);
                assertThat(fromRawJson).isEqualTo(fromString);
                assertThat(roundTrip).isEqualTo(fromString);
            }
            assertThat(new ResourceFileSpec(prefix + "cafe\u0301", 1L, 2L))
                    .isNotEqualTo(new ResourceFileSpec(prefix + "caf\u00e9", 1L, 2L));
            assertThat(ResourceFileSpec.fromPath(new Path(prefix + "cafe\u0301"), 1L, 2L))
                    .isNotEqualTo(
                            ResourceFileSpec.fromPath(new Path(prefix + "caf\u00e9"), 1L, 2L));
        }

        assertThat(
                        new ResourceFileSpec(
                                        "s3://bucket/cafe\u0301%20%2520%C3%A9\u1FEF\uD83D\uDE00",
                                        1L, 2L)
                                .uri())
                .isEqualTo("s3://bucket/cafe%CC%81%20%2520%C3%A9%E1%BF%AF%F0%9F%98%80");
        assertThat(
                        ResourceFileSpec.fromPath(
                                        new Path(
                                                "s3://bucket/cafe\u0301 100%done%20\u1FEF\uD83D\uDE00"),
                                        1L,
                                        2L)
                                .uri())
                .isEqualTo("s3://bucket/cafe%CC%81%20100%25done%2520%E1%BF%AF%F0%9F%98%80");
    }

    @Test
    void testObjectKeysMustSurvivePathNormalization() {
        for (String uri :
                new String[] {
                    "s3://bucket/models//v1",
                    "s3://bucket/models/./v1",
                    "oss://bucket/models/tmp/../v1",
                    "s3://user-marker:secret-marker@bucket//v1"
                }) {
            assertThatThrownBy(() -> new ResourceFileSpec(uri, 1L, 2L))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage("Resource URI path would change during normalization.")
                    .hasNoCause();
            assertThatThrownBy(
                            () ->
                                    JsonSerdeUtil.fromJson(
                                            specJson(uri, 1L, 2L), ResourceFileSpec.class))
                    .hasRootCauseMessage("Resource URI path would change during normalization.");
        }

        for (String uri :
                new String[] {
                    "s3://bucket/models/v1",
                    "s3://bucket/../v1",
                    "s3://bucket/models/%2E/%2e%2E/%2Fv1",
                    "s3://bucket/models/file..name",
                    "file://localhost/models//v1",
                    "/models//v1",
                    "./models/../v1"
                }) {
            assertThat(new ResourceFileSpec(uri, 1L, 2L).uri()).isEqualTo(uri);
        }

        Path normalized = new Path(URI.create("s3://bucket/models//v1"));
        assertThat(ResourceFileSpec.fromPath(normalized, 1L, 2L).uri())
                .isEqualTo("s3://bucket/models/v1");
    }

    @Test
    void testLocalEscapesMustBeValidUtf8() {
        for (String suffix :
                new String[] {
                    "%FF", "%80", "%C0%AF", "%E2%82", "%ED%A0%80", "%C3x%A9", "%20ok%FE"
                }) {
            String uri = "File://localhost/private-marker/" + suffix;
            String message = "Local resource path contains invalid UTF-8.";
            assertThatThrownBy(() -> new ResourceFileSpec(uri, 1L, 2L))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage(message)
                    .hasNoCause();
            assertThatThrownBy(() -> ResourceFileSpec.fromPath(new Path(URI.create(uri)), 1L, 2L))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage(message)
                    .hasNoCause();
            assertThatThrownBy(
                            () ->
                                    JsonSerdeUtil.fromJson(
                                            specJson(uri, 1L, 2L), ResourceFileSpec.class))
                    .hasRootCauseMessage(message);
        }

        for (String uri :
                new String[] {
                    "file:///a%EF%BF%BD", "file:///a%25FF", "file:///a%C3%A9%20b%2B", "s3://b/%FF"
                }) {
            ResourceFileSpec spec = new ResourceFileSpec(uri, 1L, 2L);
            assertThat(spec.uri()).isEqualTo(uri);
            assertThat(JsonSerdeUtil.fromJson(JsonSerdeUtil.toJson(spec), ResourceFileSpec.class))
                    .isEqualTo(spec);
        }
    }

    @Test
    void testFileAuthorityIsAsciiAndCaseInsensitive() {
        for (String authority : new String[] {"localho\u017Ft", "localho%C5%BFt"}) {
            String uri = "file://" + authority + "/file";
            String message = "Unsupported authority in resource file URI.";
            assertRejectedAcrossAllEntries(uri, message);
            assertThatThrownBy(() -> ResourceFileSpec.fromPath(new Path(URI.create(uri)), 0L, 0L))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessage(message)
                    .hasNoCause();
        }

        String uri = "FILE://LoCaLhOsT/model%2520%20v1";
        ResourceFileSpec spec = new ResourceFileSpec(uri, 1L, 2L);
        assertThat(ResourceFileSpec.fromPath(new Path(URI.create(uri)), 1L, 2L)).isEqualTo(spec);
        assertThat(JsonSerdeUtil.fromJson(JsonSerdeUtil.toJson(spec), ResourceFileSpec.class).uri())
                .isEqualTo(uri);
    }

    @Test
    void testInvalidUris() {
        for (String uri :
                new String[] {
                    null,
                    "",
                    " ",
                    "with space",
                    "100%done",
                    "s3://bucket",
                    "file:relative",
                    "q?v1",
                    "file:///same#part",
                    "file://archive.example/file",
                    "file://localhost:123/file",
                    "file://user@localhost/file"
                }) {
            assertThatThrownBy(() -> new ResourceFileSpec(uri, 0L, 0L))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(
                            () ->
                                    JsonSerdeUtil.fromJson(
                                            specJson(uri, 0L, 0L), ResourceFileSpec.class))
                    .isInstanceOf(UncheckedIOException.class);
        }

        for (String uri :
                new String[] {
                    "//archive.example/a",
                    "//localhost/a",
                    "//host_name/a",
                    "//user@localhost/a",
                    "//localhost:123/a"
                }) {
            assertRejectedAcrossAllEntries(
                    uri, "Resource URI without a scheme must not contain an authority.");
        }

        for (String uri :
                new String[] {"/dir/\uD83D", "/dir/\uDC00", "/dir/\uD83Da", "/dir/\uDC00\uD83D"}) {
            assertRejectedAcrossAllEntries(
                    uri, "Resource URI contains an unpaired Unicode surrogate.");
        }
    }

    @Test
    void testInvalidUriExceptionsDoNotLeakInput() {
        String syntaxErrorUri = "s3://user-marker:secret-marker@bucket/bad%ZZ?token=query-marker";
        assertThatThrownBy(() -> new ResourceFileSpec(syntaxErrorUri, 0L, 0L))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Invalid URI: <invalid-uri>")
                .hasNoCause();
        assertThatThrownBy(
                        () ->
                                JsonSerdeUtil.fromJson(
                                        specJson(syntaxErrorUri, 0L, 0L), ResourceFileSpec.class))
                .isInstanceOf(UncheckedIOException.class)
                .hasRootCauseInstanceOf(IllegalArgumentException.class)
                .hasRootCauseMessage("Invalid URI: <invalid-uri>");

        String fileAuthorityUri = "file://user-marker:secret-marker@localhost/resource.bin";
        assertRejectedAcrossAllEntries(
                fileAuthorityUri, "Unsupported authority in resource file URI.");
    }

    private static void assertRejectedAcrossAllEntries(String uri, String expectedMessage) {
        assertThatThrownBy(() -> new ResourceFileSpec(uri, 0L, 0L))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(expectedMessage)
                .hasNoCause();
        assertThatThrownBy(() -> ResourceFileSpec.fromPath(new Path(uri), 0L, 0L))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(expectedMessage)
                .hasNoCause();
        assertThatThrownBy(
                        () -> JsonSerdeUtil.fromJson(specJson(uri, 0L, 0L), ResourceFileSpec.class))
                .isInstanceOf(UncheckedIOException.class)
                .hasRootCauseInstanceOf(IllegalArgumentException.class)
                .hasRootCauseMessage(expectedMessage);
    }

    private static String specJson(String uri, long size, long lastModifiedTime) {
        return String.format(
                Locale.ROOT,
                "{\"uri\":%s,\"size\":%d,\"lastModifiedTime\":%d}",
                JsonSerdeUtil.toJson(uri),
                size,
                lastModifiedTime);
    }

    @Test
    void testInvalidFileMetadata() {
        assertThatThrownBy(() -> new ResourceFileSpec("/a", -2L, 0L))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ResourceFileSpec("/a", 0L, -2L))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void testInvalidJsonFieldsAreNotCoerced() {
        for (String json :
                new String[] {
                    "{\"uri\":\"x\"}",
                    "{\"uri\":\"x\",\"size\":null,\"lastModifiedTime\":0}",
                    "{\"uri\":\"x\",\"size\":1.5,\"lastModifiedTime\":0}",
                    "{\"uri\":\"x\",\"size\":0,\"lastModifiedTime\":\"17\"}",
                    "{\"uri\":false,\"size\":0,\"lastModifiedTime\":0}"
                }) {
            assertThatThrownBy(() -> JsonSerdeUtil.fromJson(json, ResourceFileSpec.class))
                    .hasRootCauseInstanceOf(IllegalArgumentException.class);
        }
    }
}
