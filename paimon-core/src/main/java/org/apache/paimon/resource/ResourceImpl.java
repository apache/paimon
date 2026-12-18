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

    /** The maximum safe size of a byte array. Some VMs reserve header words in an array. */
    private static final int MAX_ARRAY_SIZE = Integer.MAX_VALUE - 8;

    private final ResourceType resourceType;
    private final Identifier identifier;
    @Nullable private final String comment;
    private final ResourceFileSpec fileSpec;
    @Nullable private final FileIO fileIO;

    ResourceImpl(
            ResourceType resourceType,
            Identifier identifier,
            @Nullable String comment,
            ResourceFileSpec fileSpec,
            @Nullable FileIO fileIO) {
        checkArgument(resourceType != null, "Resource type must not be null.");
        checkArgument(identifier != null, "Resource identifier must not be null.");
        resourceType.validateName(identifier.getObjectName());
        this.resourceType = resourceType;
        this.identifier = identifier;
        this.comment = comment;
        this.fileSpec = fileSpec;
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
        requireFileIO();
        try {
            long size = size();
            if (size > MAX_ARRAY_SIZE) {
                throw new IOException(
                        String.format(
                                "Resource %s is too large to materialize as byte[]: %d, "
                                        + "maximum is %d. Use newInputStream() instead.",
                                fullName(), size, MAX_ARRAY_SIZE));
            }
            try (SeekableInputStream in = newInputStream()) {
                return IOUtils.readFully(in, false);
            }
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    @Override
    public SeekableInputStream newInputStream() throws IOException {
        FileIO io = requireFileIO();
        URI uri = URI.create(fileSpec.uri());
        if ("file".equalsIgnoreCase(uri.getScheme())
                && "localhost".equalsIgnoreCase(uri.getRawAuthority())) {
            uri = URI.create("file://" + uri.getRawPath());
        }
        return io.newInputStream(new Path(uri));
    }

    private FileIO requireFileIO() {
        if (fileIO == null) {
            throw new IllegalStateException(
                    "Resource "
                            + fullName()
                            + " has no FileIO. Retrieve it through a Catalog before reading.");
        }
        return fileIO;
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
