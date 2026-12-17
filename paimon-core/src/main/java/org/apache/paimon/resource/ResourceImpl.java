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

import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.utils.IOUtils;

import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.annotation.JsonGetter;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.annotation.JsonIgnore;

import javax.annotation.Nullable;

import java.io.IOException;
import java.net.URI;
import java.util.Objects;
import java.util.Optional;
import java.util.regex.Pattern;

import static org.apache.paimon.utils.Preconditions.checkArgument;

/** Implementation of {@link Resource}. */
public class ResourceImpl implements Resource {

    private static final long serialVersionUID = 1L;
    private static final Pattern URI_SCHEME = Pattern.compile("^[A-Za-z][A-Za-z0-9+.-]*:");

    private final ResourceType resourceType;
    private final Identifier identifier;
    @Nullable private final String comment;
    private final ResourceFileSpec fileSpec;
    @Nullable private final FileIO fileIO;

    public ResourceImpl(
            ResourceType resourceType,
            Identifier identifier,
            @Nullable String comment,
            String uri,
            long size,
            long lastModifiedTime,
            @Nullable FileIO fileIO) {
        checkArgument(resourceType != null, "Resource type must not be null.");
        checkArgument(identifier != null, "Resource identifier must not be null.");
        resourceType.validateName(identifier.getObjectName());
        this.resourceType = resourceType;
        this.identifier = identifier;
        this.comment = comment;
        this.fileSpec = new ResourceFileSpec(uri, size, lastModifiedTime);
        this.fileIO = fileIO;
    }

    @JsonGetter("name")
    @Override
    public String name() {
        return identifier.getObjectName();
    }

    @JsonGetter("fullName")
    @Override
    public String fullName() {
        return identifier.getFullName();
    }

    @JsonIgnore
    @Override
    public Identifier identifier() {
        return identifier;
    }

    @JsonGetter("comment")
    @Nullable
    private String commentOrNull() {
        return comment;
    }

    @Override
    public Optional<String> comment() {
        return Optional.ofNullable(comment);
    }

    @JsonGetter("uri")
    @Override
    public String uri() {
        return fileSpec.uri();
    }

    @JsonGetter("size")
    @Override
    public long size() {
        return fileSpec.size();
    }

    @JsonGetter("lastModifiedTime")
    @Override
    public long lastModifiedTime() {
        return fileSpec.lastModifiedTime();
    }

    @JsonGetter("resourceType")
    private String resourceTypeValue() {
        return resourceType().getValue();
    }

    @Override
    public ResourceType resourceType() {
        return resourceType;
    }

    @Override
    public byte[] toBytes() {
        try {
            return IOUtils.readFully(newInputStream(), true);
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    @Override
    public SeekableInputStream newInputStream() throws IOException {
        if (fileIO == null) {
            throw new IllegalStateException(
                    "Resource "
                            + fullName()
                            + " has no FileIO. Retrieve it through a Catalog before reading.");
        }
        return fileIO.newInputStream(toResourcePath(fileSpec.uri()));
    }

    private static Path toResourcePath(String uri) {
        if (!hasUriScheme(uri)) {
            return new Path(uri);
        }
        // Paimon Path.toString() historically leaves spaces, '#', and '?' unescaped.
        // Parsing through URI preserves standard percent-escapes without double-encoding.
        URI parsed = URI.create(uri.replace(" ", "%20").replace("#", "%23").replace("?", "%3F"));
        if ("file".equalsIgnoreCase(parsed.getScheme())) {
            String authority = parsed.getAuthority();
            if (authority != null && !authority.isEmpty()) {
                if ("localhost".equalsIgnoreCase(authority)) {
                    String rawPath = parsed.getRawPath();
                    if (rawPath != null && rawPath.startsWith("/")) {
                        return new Path(URI.create("file://" + rawPath));
                    }
                    throw new IllegalArgumentException("Invalid local resource file URI: " + uri);
                }
                throw new IllegalArgumentException(
                        "Unsupported authority in resource file URI: " + authority);
            }
        }
        return new Path(parsed);
    }

    private static boolean hasUriScheme(String uri) {
        return URI_SCHEME.matcher(uri).lookingAt() && !isWindowsDrive(uri);
    }

    private static boolean isWindowsDrive(String uri) {
        if (uri.length() < 2 || uri.charAt(1) != ':') {
            return false;
        }
        if (uri.length() == 2) {
            return true;
        }
        char third = uri.charAt(2);
        return third == '\\' || (third == '/' && (uri.length() == 3 || uri.charAt(3) != '/'));
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        ResourceImpl that = (ResourceImpl) o;
        return resourceType == that.resourceType
                && Objects.equals(identifier, that.identifier)
                && Objects.equals(comment, that.comment)
                && Objects.equals(fileSpec, that.fileSpec);
    }

    @Override
    public int hashCode() {
        return Objects.hash(resourceType, identifier, comment, fileSpec);
    }
}
