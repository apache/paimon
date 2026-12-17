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

import static org.apache.paimon.utils.Preconditions.checkArgument;

/** Implementation of {@link Resource}. */
public class ResourceImpl implements Resource {

    private static final long serialVersionUID = 1L;

    private final ResourceType resourceType;
    private final Identifier identifier;
    @Nullable private final String comment;
    private final String uri;
    private final long size;
    private final long lastModifiedTime;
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
        this.uri = uri;
        this.size = size;
        this.lastModifiedTime = lastModifiedTime;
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
    public Identifier identifier() {
        return identifier;
    }

    @JsonGetter("comment")
    public @Nullable String commentOrNull() {
        return comment;
    }

    @Override
    public Optional<String> comment() {
        return Optional.ofNullable(comment);
    }

    @JsonGetter("uri")
    @Override
    public String uri() {
        return uri;
    }

    @JsonGetter("size")
    @Override
    public long size() {
        return size;
    }

    @JsonGetter("lastModifiedTime")
    @Override
    public long lastModifiedTime() {
        return lastModifiedTime;
    }

    @JsonGetter("resourceType")
    public String resourceTypeValue() {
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
        return fileIO.newInputStream(toResourcePath(uri, true));
    }

    /**
     * Converts a Resource URI to a Paimon {@link Path} for {@link FileIO} selection without failing
     * metadata queries on unsupported local authorities.
     */
    public static Path toFileIOPath(String uri) {
        return toResourcePath(uri, false);
    }

    private static Path toResourcePath(String uri, boolean validateAuthority) {
        // Paimon Path.toString() historically leaves spaces and '#' unescaped.
        // Percent escapes in Resource file URIs retain their standard URI meaning.
        if (uri.regionMatches(true, 0, "file:", 0, 5)) {
            URI parsed = URI.create(uri.replace(" ", "%20").replace("#", "%23"));
            String authority = parsed.getAuthority();
            if (authority != null && !authority.isEmpty()) {
                if ("localhost".equalsIgnoreCase(authority)) {
                    String rawPath = parsed.getRawPath();
                    if (rawPath != null && rawPath.startsWith("/")) {
                        return new Path(URI.create("file://" + rawPath));
                    }
                    if (validateAuthority) {
                        throw new IllegalArgumentException(
                                "Invalid local resource file URI: " + uri);
                    }
                } else if (validateAuthority) {
                    throw new IllegalArgumentException(
                            "Unsupported authority in resource file URI: " + authority);
                }
            }
            return new Path(parsed);
        }
        return new Path(uri);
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
                && size == that.size
                && lastModifiedTime == that.lastModifiedTime
                && Objects.equals(identifier, that.identifier)
                && Objects.equals(comment, that.comment)
                && Objects.equals(uri, that.uri);
    }

    @Override
    public int hashCode() {
        return Objects.hash(resourceType, identifier, comment, uri, size, lastModifiedTime);
    }
}
