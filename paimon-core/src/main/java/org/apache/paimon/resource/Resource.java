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
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.SeekableInputStream;

import javax.annotation.Nullable;

import java.io.IOException;
import java.io.Serializable;
import java.util.Optional;

/**
 * A resource provides basic abstraction for external resources managed by Paimon, such as files,
 * archives, JARs, and Python scripts.
 *
 * <p>Replacing a file at the same URI does not guarantee that cached content is refreshed. Use a
 * new URI or invalidate the content cache when replacing a file.
 *
 * @since 2.2.0
 */
@Public
public interface Resource extends Serializable {

    /** Identifier of this resource. */
    Identifier identifier();

    /** A name to identify this resource. */
    String name();

    /** Full name of the resource, default is database.resourceName. */
    String fullName();

    /** Optional comment describing this resource. */
    Optional<String> comment();

    /** The percent-encoded URI or URI reference of this resource. */
    String uri();

    /** The size of this resource in bytes. */
    long size();

    /** The last modified time of this resource in milliseconds since epoch. */
    long lastModifiedTime();

    /** The type of this resource. */
    ResourceType resourceType();

    /** Returns the contents of this resource as bytes. */
    byte[] toBytes();

    /** Opens a new input stream for this resource. */
    SeekableInputStream newInputStream() throws IOException;

    /**
     * Creates a {@link Resource} instance based on the given {@link ResourceType}.
     *
     * @param resourceType the type of resource to create
     * @param identifier the identifier of the resource
     * @param comment optional comment describing the resource
     * @param uri the percent-encoded URI or URI reference described by {@link ResourceFileSpec}.
     *     For a Paimon {@link Path}, use {@link #fromPath}.
     * @param size the size of the resource in bytes
     * @param lastModifiedTime the last modified time in milliseconds since epoch
     * @param fileIO the {@link FileIO} used to read the resource URI
     * @return a concrete {@link Resource} instance
     */
    static Resource toResource(
            ResourceType resourceType,
            Identifier identifier,
            @Nullable String comment,
            String uri,
            long size,
            long lastModifiedTime,
            @Nullable FileIO fileIO) {
        return new ResourceImpl(
                resourceType,
                identifier,
                comment,
                new ResourceFileSpec(uri, size, lastModifiedTime),
                fileIO);
    }

    /** Creates a resource from a Paimon path, preserving literal percent signs in file names. */
    static Resource fromPath(
            ResourceType resourceType,
            Identifier identifier,
            @Nullable String comment,
            Path path,
            long size,
            long lastModifiedTime,
            @Nullable FileIO fileIO) {
        return new ResourceImpl(
                resourceType,
                identifier,
                comment,
                ResourceFileSpec.fromPath(path, size, lastModifiedTime),
                fileIO);
    }
}
