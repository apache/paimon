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

import org.apache.paimon.annotation.Experimental;
import org.apache.paimon.fs.Path;
import org.apache.paimon.utils.SensitiveConfigUtils;

import org.apache.paimon.shade.guava30.com.google.common.base.Ascii;
import org.apache.paimon.shade.guava30.com.google.common.base.Utf8;
import org.apache.paimon.shade.guava30.com.google.common.net.PercentEscaper;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.annotation.JsonCreator;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.annotation.JsonGetter;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.databind.JsonNode;

import java.io.Serializable;
import java.net.URI;
import java.util.Objects;

import static org.apache.paimon.utils.Preconditions.checkArgument;

/**
 * The current file of a resource version. A value of -1 denotes an unknown size or time.
 *
 * <p>The location is a percent-encoded hierarchical URI or URI reference with a non-empty path and
 * no query or fragment. A URI reference without a scheme must not contain an authority (for
 * example, {@code //host/path} is rejected). With or without a scheme, {@code %20} denotes a space
 * and {@code %2520} denotes a literal {@code %20}. Use {@link #fromPath} for a Paimon path.
 *
 * <p>For {@code file} URIs the authority must be empty or {@code localhost} (ASCII,
 * case-insensitive). Escaped path bytes must be valid UTF-8. Use an explicit file URI for Windows
 * drive paths, such as {@code file:///C:/models/v1}. For other explicit schemes the raw path must
 * survive conversion to a Paimon {@link Path} unchanged. For example, collapsing {@code a//b} to
 * {@code a/b} could select a different object.
 *
 * <p>Creating a file spec does not check existence or permissions.
 *
 * @since 2.2.0
 */
@Experimental
public final class ResourceFileSpec implements Serializable {
    private static final long serialVersionUID = 1L;

    // Encode non-ASCII code points directly without URI.toASCIIString() NFC normalization;
    // keep '%' safe so existing %HH escapes already validated by URI.create are not double-encoded.
    private static final PercentEscaper NON_ASCII_ESCAPER =
            new PercentEscaper("-._~:/[]@!$&'()*+,;=%", false);
    private final String uri;
    private final long size;
    private final long lastModifiedTime;

    /**
     * Uses the encoded URI of the supplied path, preserving literal percent signs. Any components
     * already normalized away when constructing the path cannot be recovered.
     */
    public static ResourceFileSpec fromPath(Path path, long size, long lastModifiedTime) {
        checkArgument(path != null, "Resource path must not be null.");
        URI uri = path.toUri();
        String encoded = uri.toString();
        if (uri.getScheme() == null && uri.getRawAuthority() == null) {
            // URI.relativize can leave a colon in the first segment. Keep it from becoming a
            // scheme when the URI reference is parsed again (RFC 3986, section 4.2).
            String rawPath = uri.getRawPath();
            int colon = rawPath.indexOf(':');
            if (colon >= 0 && rawPath.lastIndexOf('/', colon) < 0) {
                encoded = "./" + encoded;
            }
        }
        return new ResourceFileSpec(encoded, size, lastModifiedTime);
    }

    /**
     * @param uri the encoded URI or URI reference
     * @param size the file size in bytes, or -1 if unknown
     * @param lastModifiedTime the modification time in milliseconds since the epoch, or -1 if
     *     unknown
     * @throws IllegalArgumentException if the location, size or modification time is invalid
     */
    public ResourceFileSpec(String uri, long size, long lastModifiedTime) {
        checkArgument(uri != null, "Resource URI must not be null.");
        URI parsed;
        try {
            parsed = URI.create(uri);
        } catch (IllegalArgumentException e) {
            throw SensitiveConfigUtils.invalidUri(uri);
        }
        checkArgument(
                !parsed.isOpaque() && !parsed.getRawPath().isEmpty(),
                "Resource URI must have a non-empty path.");
        checkArgument(
                parsed.getRawQuery() == null && parsed.getRawFragment() == null,
                "Resource URI must not contain a query or fragment.");
        checkArgument(
                parsed.getScheme() != null || parsed.getRawAuthority() == null,
                "Resource URI without a scheme must not contain an authority.");
        if ("file".equalsIgnoreCase(parsed.getScheme())) {
            String authority = parsed.getRawAuthority();
            checkArgument(
                    authority == null || Ascii.equalsIgnoreCase("localhost", authority),
                    "Unsupported authority in resource file URI.");
            checkArgument(hasUtf8Path(parsed), "Local resource path contains invalid UTF-8.");
        } else if (parsed.getScheme() != null) {
            checkArgument(
                    parsed.getRawPath().equals(new Path(parsed).toUri().getRawPath()),
                    "Resource URI path would change during normalization.");
        }
        checkArgument(size >= -1, "Resource size must be non-negative or -1 (unknown).");
        checkArgument(
                lastModifiedTime >= -1,
                "Resource modification time must be non-negative or -1 (unknown).");
        try {
            this.uri = NON_ASCII_ESCAPER.escape(uri);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException(
                    "Resource URI contains an unpaired Unicode surrogate.");
        }
        this.size = size;
        this.lastModifiedTime = lastModifiedTime;
    }

    /** Returns whether each run of percent escapes in a hierarchical URI's path is valid UTF-8. */
    private static boolean hasUtf8Path(URI uri) {
        // Check before URI.getPath() can replace malformed UTF-8 and select a different file.
        String rawPath = uri.getRawPath();
        int pos = rawPath.indexOf('%');
        if (pos < 0) {
            return true;
        }

        byte[] bytes = new byte[(rawPath.length() - pos) / 3];
        while (pos >= 0) {
            int length = 0;
            do {
                int high = Character.digit(rawPath.charAt(pos + 1), 16);
                int low = Character.digit(rawPath.charAt(pos + 2), 16);
                bytes[length++] = (byte) ((high << 4) | low);
                pos += 3;
            } while (pos < rawPath.length() && rawPath.charAt(pos) == '%');
            if (!Utf8.isWellFormed(bytes, 0, length)) {
                return false;
            }
            pos = rawPath.indexOf('%', pos);
        }
        return true;
    }

    @JsonCreator
    private static ResourceFileSpec fromJson(
            @JsonProperty("uri") JsonNode uri,
            @JsonProperty("size") JsonNode size,
            @JsonProperty("lastModifiedTime") JsonNode lastModifiedTime) {
        checkArgument(uri != null && uri.isTextual(), "Resource field 'uri' must be a string.");
        checkArgument(
                size != null && size.isIntegralNumber() && size.canConvertToLong(),
                "Resource field 'size' must be a 64-bit integer.");
        checkArgument(
                lastModifiedTime != null
                        && lastModifiedTime.isIntegralNumber()
                        && lastModifiedTime.canConvertToLong(),
                "Resource field 'lastModifiedTime' must be a 64-bit integer.");
        return new ResourceFileSpec(
                uri.textValue(), size.longValue(), lastModifiedTime.longValue());
    }

    /**
     * Returns the percent-encoded URI or URI reference.
     *
     * <p>To construct a Paimon {@link Path}, use {@code new Path(URI.create(spec.uri()))}. The
     * {@link Path#Path(String)} constructor expects unescaped path text.
     */
    @JsonGetter("uri")
    public String uri() {
        return uri;
    }

    /** Returns the file size in bytes, or -1 if unknown. */
    @JsonGetter("size")
    public long size() {
        return size;
    }

    /** Returns the modification time in milliseconds since the epoch, or -1 if unknown. */
    @JsonGetter("lastModifiedTime")
    public long lastModifiedTime() {
        return lastModifiedTime;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        ResourceFileSpec that = (ResourceFileSpec) o;
        return size == that.size
                && lastModifiedTime == that.lastModifiedTime
                && Objects.equals(uri, that.uri);
    }

    @Override
    public int hashCode() {
        return Objects.hash(uri, size, lastModifiedTime);
    }
}
