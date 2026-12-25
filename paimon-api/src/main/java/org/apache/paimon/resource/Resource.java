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
import org.apache.paimon.catalog.Identifier;

import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.annotation.JsonGetter;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.annotation.JsonProperty;

import javax.annotation.Nullable;

import java.io.Serializable;
import java.util.Objects;
import java.util.Optional;

import static org.apache.paimon.utils.Preconditions.checkArgument;

/**
 * Logical metadata shared by all versions of a resource. A resource can be created before any file
 * is uploaded. Its name is independent of the file name and need not have a type-specific suffix.
 *
 * <p>A catalog's {@code alterResource} operation changes only logical properties such as the
 * comment. Publishing different content requires a new version.
 *
 * @since 2.2.0
 */
@Experimental
public final class Resource implements Serializable {

    private static final long serialVersionUID = 1L;

    @JsonProperty("identifier")
    private final Identifier identifier;

    private final ResourceType resourceType;

    @Nullable
    @JsonProperty("comment")
    private final String comment;

    /**
     * @param identifier the resource identifier
     * @param resourceType the kind of resource
     * @param comment an optional description
     * @throws IllegalArgumentException if the identifier, name or type is null
     */
    public Resource(Identifier identifier, ResourceType resourceType, @Nullable String comment) {
        checkArgument(identifier != null, "Resource identifier must not be null.");
        checkArgument(identifier.getObjectName() != null, "Resource name must not be null.");
        checkArgument(resourceType != null, "Resource type must not be null.");
        this.identifier = identifier;
        this.resourceType = resourceType;
        this.comment = comment;
    }

    public Identifier identifier() {
        return identifier;
    }

    public String name() {
        return identifier.getObjectName();
    }

    public String fullName() {
        return identifier.getFullName();
    }

    public ResourceType resourceType() {
        return resourceType;
    }

    @JsonGetter("resourceType")
    private String resourceTypeValue() {
        return resourceType.getValue();
    }

    public Optional<String> comment() {
        return Optional.ofNullable(comment);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof Resource)) {
            return false;
        }
        Resource that = (Resource) o;
        return identifier.equals(that.identifier)
                && resourceType == that.resourceType
                && Objects.equals(comment, that.comment);
    }

    @Override
    public int hashCode() {
        return Objects.hash(identifier, resourceType, comment);
    }
}
