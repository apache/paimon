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

import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.annotation.JsonUnwrapped;

import javax.annotation.Nullable;

import java.io.Serializable;
import java.util.Objects;
import java.util.Optional;

import static org.apache.paimon.utils.Preconditions.checkArgument;

/**
 * Metadata for one published version of a {@link Resource}. The version number identifies the
 * version within the resource. Its optional alias and file location reflect the time of lookup.
 *
 * <p>Publishing different content requires a new version. The same content may move to a new
 * location without changing the version number.
 *
 * @since 2.2.0
 */
@Experimental
public final class ResourceVersion implements Serializable {

    private static final long serialVersionUID = 1L;

    @JsonUnwrapped private final Resource resource;

    @JsonProperty("version")
    private final int version;

    @Nullable
    @JsonProperty("alias")
    private final String alias;

    @JsonUnwrapped private final ResourceFileSpec fileSpec;

    /**
     * @param resource the logical resource that owns this version
     * @param version a non-negative version number
     * @param alias an optional alias
     * @param fileSpec the file associated with this version
     * @throws IllegalArgumentException if the resource or file is missing or the version is
     *     negative
     */
    public ResourceVersion(
            Resource resource, int version, @Nullable String alias, ResourceFileSpec fileSpec) {
        checkArgument(resource != null, "Resource must not be null.");
        checkArgument(version >= 0, "Resource version must be non-negative.");
        checkArgument(fileSpec != null, "Resource version requires an uploaded file.");
        this.resource = resource;
        this.version = version;
        this.alias = alias;
        this.fileSpec = fileSpec;
    }

    public Resource resource() {
        return resource;
    }

    public int version() {
        return version;
    }

    /** Returns the alias observed at resolution time. It may now point to a different version. */
    public Optional<String> alias() {
        return Optional.ofNullable(alias);
    }

    public ResourceFileSpec fileSpec() {
        return fileSpec;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof ResourceVersion)) {
            return false;
        }
        ResourceVersion that = (ResourceVersion) o;
        return version == that.version
                && resource.equals(that.resource)
                && Objects.equals(alias, that.alias)
                && fileSpec.equals(that.fileSpec);
    }

    @Override
    public int hashCode() {
        return Objects.hash(resource, version, alias, fileSpec);
    }
}
