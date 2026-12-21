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

package org.apache.paimon.fs;

import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.data.BlobDescriptor;
import org.apache.paimon.options.Options;

import java.io.IOException;
import java.time.Duration;
import java.util.List;

/**
 * A {@link FileIO} for plugin jar. {@link FileIO} is serializable, so plugin FileIO should be
 * transient.
 */
public abstract class PluginFileIO implements FileIO, HadoopOptionsProvider {

    private static final long serialVersionUID = 1L;

    protected Options options;

    private transient volatile FileIO lazyFileIO;

    @Override
    public void configure(CatalogContext context) {
        // Do not get Hadoop Configuration in CatalogOptions
        // The class is in different classloader from pluginClassLoader!
        this.options = context.options();
    }

    public Options options() {
        return options;
    }

    @Override
    public Options hadoopOptions(Path path, String opType) {
        return options;
    }

    @Override
    public SeekableInputStream newInputStream(Path path) throws IOException {
        return wrap(() -> fileIO(path).newInputStream(path));
    }

    @Override
    public PositionOutputStream newOutputStream(Path path, boolean overwrite) throws IOException {
        return wrap(() -> fileIO(path).newOutputStream(path, overwrite));
    }

    @Override
    public FileStatus getFileStatus(Path path) throws IOException {
        return wrap(() -> fileIO(path).getFileStatus(path));
    }

    @Override
    public FileStatus[] listStatus(Path path) throws IOException {
        return wrap(() -> fileIO(path).listStatus(path));
    }

    @Override
    public RemoteIterator<FileStatus> listStatusIterative(Path path) throws IOException {
        return wrapIterator(() -> fileIO(path).listStatusIterative(path));
    }

    private RemoteIterator<FileStatus> wrapIterator(Func<RemoteIterator<FileStatus>> func)
            throws IOException {
        RemoteIterator<FileStatus> entries = wrap(func);
        return new RemoteIterator<FileStatus>() {
            @Override
            public boolean hasNext() throws IOException {
                return wrap(entries::hasNext);
            }

            @Override
            public FileStatus next() throws IOException {
                return wrap(entries::next);
            }
        };
    }

    @Override
    public boolean exists(Path path) throws IOException {
        return wrap(() -> fileIO(path).exists(path));
    }

    @Override
    public boolean delete(Path path, boolean recursive) throws IOException {
        return wrap(() -> fileIO(path).delete(path, recursive));
    }

    @Override
    public boolean supportsBatchDelete(Path path) {
        try {
            return wrap(() -> fileIO(path).supportsBatchDelete(path));
        } catch (IOException e) {
            LOG.debug("Failed to check batch delete support for {}", path, e);
            return false;
        }
    }

    @Override
    public void deleteFilesQuietly(List<Path> files) {
        if (files == null || files.isEmpty()) {
            return;
        }
        try {
            wrap(
                    () -> {
                        fileIO(files.get(0)).deleteFilesQuietly(files);
                        return null;
                    });
        } catch (IOException e) {
            LOG.warn(
                    "Exception occurs when batch deleting {} files, falling back to single delete.",
                    files.size(),
                    e);
            FileIO.super.deleteFilesQuietly(files);
        }
    }

    @Override
    public boolean mkdirs(Path path) throws IOException {
        return wrap(() -> fileIO(path).mkdirs(path));
    }

    @Override
    public boolean rename(Path src, Path dst) throws IOException {
        return wrap(() -> fileIO(src).rename(src, dst));
    }

    @Override
    public boolean tryToWriteAtomic(Path path, String content) throws IOException {
        return wrap(() -> fileIO(path).tryToWriteAtomic(path, content));
    }

    @Override
    public RemoteIterator<FileStatus> listFilesIterative(Path path, boolean recursive)
            throws IOException {
        // the interface default would hide the plugin FileIO's iterative listing override and
        // list each directory with listStatus instead
        return wrapIterator(() -> fileIO(path).listFilesIterative(path, recursive));
    }

    @Override
    public String createBlobPresignedUrl(
            Path tableRoot, BlobDescriptor descriptor, Duration validity) throws IOException {
        return wrap(
                () ->
                        fileIO(new Path(descriptor.uri()))
                                .createBlobPresignedUrl(tableRoot, descriptor, validity));
    }

    private FileIO fileIO(Path path) throws IOException {
        if (lazyFileIO == null) {
            synchronized (this) {
                if (lazyFileIO == null) {
                    lazyFileIO = wrap(() -> createFileIO(path));
                }
            }
        }
        return lazyFileIO;
    }

    protected abstract FileIO createFileIO(Path path);

    protected abstract ClassLoader pluginClassLoader();

    private <T> T wrap(Func<T> func) throws IOException {
        ClassLoader cl = Thread.currentThread().getContextClassLoader();
        try {
            Thread.currentThread().setContextClassLoader(pluginClassLoader());
            return func.apply();
        } finally {
            Thread.currentThread().setContextClassLoader(cl);
        }
    }

    /** Apply function with wrapping classloader. */
    @FunctionalInterface
    protected interface Func<T> {
        T apply() throws IOException;
    }
}
