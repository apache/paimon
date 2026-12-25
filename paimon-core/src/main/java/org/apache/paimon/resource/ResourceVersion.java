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
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.ResolvingFileIO;
import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.fs.cache.CachingFileIO;
import org.apache.paimon.fs.hadoop.HadoopFileIO;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.utils.IOUtils;
import org.apache.paimon.utils.ResourceUriUtils;

import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.annotation.JsonIgnore;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.annotation.JsonUnwrapped;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.LocalFileSystem;
import org.apache.hadoop.fs.RawLocalFileSystem;

import javax.annotation.Nullable;

import java.io.IOException;
import java.io.Serializable;
import java.net.URI;
import java.util.Objects;
import java.util.Optional;

import static org.apache.paimon.utils.Preconditions.checkArgument;

/**
 * A snapshot of a selected {@link Resource} version. Equality includes the resource metadata,
 * version number, alias and file description. The {@link FileIO} is excluded.
 *
 * <p>Each published version identifies fixed content. Different content requires a new version. The
 * catalog and storage layer may relocate identical content and are responsible for preserving it. A
 * URI, size and modification time alone cannot guarantee access to historical bytes.
 *
 * <p>Callers decide whether and when to update a reference. Reads use the file location recorded
 * here without resolving an alias again or looking up the latest version. Overwriting that URI can
 * change subsequent reads or leave cached data stale.
 *
 * <p>Reads use the permissions of the supplied FileIO. Callers must authorize access to the file
 * before reading it. Unchecked exceptions from the FileIO propagate to the caller.
 *
 * @since 2.2.0
 */
@Experimental
public final class ResourceVersion implements Serializable {

    private static final long serialVersionUID = 1L;

    /** Some VMs reserve header words in an array. */
    private static final int MAX_ARRAY_SIZE = Integer.MAX_VALUE - 8;

    @JsonUnwrapped private final Resource resource;

    @JsonProperty("version")
    private final int version;

    @Nullable
    @JsonProperty("alias")
    private final String alias;

    @JsonUnwrapped private final ResourceFileSpec fileSpec;

    @Nullable @JsonIgnore private final FileIO fileIO;

    /**
     * @param resource the logical resource that owns this version
     * @param version a non-negative version number
     * @param alias an optional alias
     * @param fileSpec the selected file, constructed from an encoded URI or via {@link
     *     ResourceFileSpec#fromPath}
     * @param fileIO the reader, or null for metadata-only access
     * @throws IllegalArgumentException if the resource or file is missing or the version is
     *     negative
     */
    public ResourceVersion(
            Resource resource,
            int version,
            @Nullable String alias,
            ResourceFileSpec fileSpec,
            @Nullable FileIO fileIO) {
        checkArgument(resource != null, "Resource must not be null.");
        checkArgument(version >= 0, "Resource version must be non-negative.");
        checkArgument(fileSpec != null, "Resource version requires an uploaded file.");
        this.resource = resource;
        this.version = version;
        this.alias = alias;
        this.fileSpec = fileSpec;
        this.fileIO = fileIO;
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

    /**
     * Opens a fresh stream for this version, regardless of the declared size. The caller must close
     * the stream.
     *
     * <p>For paths without a scheme, the built-in local and resolving readers and Hadoop's standard
     * local file systems require UTF-8. Other backends may use raw bytes in object keys.
     *
     * @throws IllegalStateException if no FileIO was supplied
     * @throws IllegalArgumentException if the file authority or local UTF-8 encoding is invalid
     * @throws IOException if the file cannot be opened
     */
    public SeekableInputStream newInputStream() throws IOException {
        FileIO io = requireFileIO();
        URI uri = URI.create(fileSpec.uri());
        if ("file".equalsIgnoreCase(uri.getScheme())) {
            // FileIO lookup is case-sensitive and expects no authority, even for localhost.
            ResourceUriUtils.validateFileAuthority(uri);
            uri = URI.create("file://" + uri.getRawPath());
        } else if (!ResourceUriUtils.hasUtf8Path(uri) && usesLocalPath(io, uri)) {
            throw ResourceUriUtils.invalidLocalPathEncoding();
        }
        return io.newInputStream(new Path(uri));
    }

    // Only infer decoding for built-in readers. Subclasses can open raw object keys instead.
    private static boolean usesLocalPath(FileIO io, URI uri) throws IOException {
        while (io.getClass() == CachingFileIO.class) {
            io = ((CachingFileIO) io).delegate();
        }
        if (io instanceof LocalFileIO) {
            return usesLocalFileDecoder((LocalFileIO) io);
        }
        if (uri.getScheme() != null) {
            return false;
        }
        if (io.getClass() == ResolvingFileIO.class) {
            return true;
        }
        if (io.getClass() == HadoopFileIO.class) {
            Configuration conf = ((HadoopFileIO) io).hadoopConf();
            String scheme = FileSystem.getDefaultUri(conf).getScheme();
            if ("file".equalsIgnoreCase(scheme)) {
                Class<?> fs = FileSystem.getFileSystemClass(scheme, conf);
                return fs == LocalFileSystem.class || fs == RawLocalFileSystem.class;
            }
        }
        return false;
    }

    // LocalFileIO.newInputStream calls toFile, which decodes the URI. A subclass can replace
    // either step. Only inspect these public methods for a malformed key on a subclass.
    private static boolean usesLocalFileDecoder(LocalFileIO io) throws IOException {
        Class<?> type = io.getClass();
        if (type == LocalFileIO.class) {
            return true;
        }
        try {
            return type.getMethod("newInputStream", Path.class).getDeclaringClass()
                            == LocalFileIO.class
                    && type.getMethod("toFile", Path.class).getDeclaringClass()
                            == LocalFileIO.class;
        } catch (NoSuchMethodException e) {
            throw new IOException("Cannot identify the local file reader.", e);
        }
    }

    /**
     * Reads the entire file into memory and closes the stream. A declared size above {@code
     * Integer.MAX_VALUE - 8} is rejected before opening the file. Otherwise this reads to EOF, even
     * for an unknown or understated size. The actual contents and temporary buffers must fit in
     * memory. Use {@link #newInputStream()} for large files.
     *
     * @throws IllegalStateException if no FileIO was supplied
     * @throws IllegalArgumentException if the file authority or local UTF-8 encoding is invalid
     * @throws RuntimeException wrapping an {@link IOException} if the declared size is too large or
     *     opening, reading or closing the stream fails with an IOException
     */
    public byte[] toBytes() {
        requireFileIO();
        try {
            long size = fileSpec.size();
            if (size > MAX_ARRAY_SIZE) {
                throw new IOException(
                        String.format(
                                "Resource %s is too large to materialize as byte[]: %d, "
                                        + "maximum is %d. Use newInputStream() instead.",
                                resource.fullName(), size, MAX_ARRAY_SIZE));
            }
            try (SeekableInputStream in = newInputStream()) {
                return IOUtils.readFully(in, false);
            }
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    private FileIO requireFileIO() {
        if (fileIO == null) {
            throw new IllegalStateException("Resource " + resource.fullName() + " has no FileIO.");
        }
        return fileIO;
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
