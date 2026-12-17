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

import org.apache.paimon.annotation.Public;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.fs.SeekableInputStream;

import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.annotation.JsonGetter;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.annotation.JsonIgnore;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.Objects;
import java.util.Optional;

import static org.apache.paimon.utils.Preconditions.checkArgument;

/**
 * A selected resource version with a non-negative version number, an optional alias, and one
 * current file.
 *
 * <p>Equality is based on the version number, alias, and resource metadata at the time the version
 * was retrieved.
 *
 * @since 2.2.0
 */
@Public
public class ResourceVersion implements Resource {
    private static final long serialVersionUID = 1L;
    private final int version;
    @Nullable private final String alias;
    private final Resource resource;

    public ResourceVersion(int version, @Nullable String alias, Resource resource) {
        checkArgument(version >= 0, "Resource version must be non-negative.");
        checkArgument(resource != null, "Resource version requires an uploaded file.");
        checkArgument(
                resource.identifier() != null, "Resource version identifier must not be null.");
        this.version = version;
        this.alias = alias;
        this.resource = resource;
    }

    @JsonIgnore
    @Override
    public Identifier identifier() {
        return resource.identifier();
    }

    @JsonGetter("version")
    public int version() {
        return version;
    }

    public Optional<String> alias() {
        return Optional.ofNullable(alias);
    }

    @JsonGetter("alias")
    @Nullable
    private String aliasOrNull() {
        return alias;
    }

    @JsonGetter("name")
    @Override
    public String name() {
        return resource.name();
    }

    @JsonGetter("fullName")
    @Override
    public String fullName() {
        return resource.fullName();
    }

    @Override
    public Optional<String> comment() {
        return resource.comment();
    }

    @JsonGetter("comment")
    @Nullable
    private String commentOrNull() {
        return comment().orElse(null);
    }

    @JsonGetter("uri")
    @Override
    public String uri() {
        return resource.uri();
    }

    @JsonGetter("size")
    @Override
    public long size() {
        return resource.size();
    }

    @JsonGetter("lastModifiedTime")
    @Override
    public long lastModifiedTime() {
        return resource.lastModifiedTime();
    }

    @Override
    public ResourceType resourceType() {
        return resource.resourceType();
    }

    @JsonGetter("resourceType")
    private String resourceTypeValue() {
        return resourceType().getValue();
    }

    @Override
    public byte[] toBytes() {
        return resource.toBytes();
    }

    @Override
    public SeekableInputStream newInputStream() throws IOException {
        return resource.newInputStream();
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        ResourceVersion that = (ResourceVersion) o;
        return version == that.version
                && Objects.equals(alias, that.alias)
                && Objects.equals(resource, that.resource);
    }

    @Override
    public int hashCode() {
        return Objects.hash(version, alias, resource);
    }
}
