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

package org.apache.paimon.fs.hadoop;

import org.apache.paimon.annotation.VisibleForTesting;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.FileStatus;
import org.apache.paimon.fs.HadoopJobOptions;
import org.apache.paimon.fs.HadoopOptionsProvider;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.PositionOutputStream;
import org.apache.paimon.fs.RemoteIterator;
import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.hadoop.SerializableConfiguration;
import org.apache.paimon.options.OptionsUtils;
import org.apache.paimon.utils.FileIOUtils;
import org.apache.paimon.utils.FunctionWithException;
import org.apache.paimon.utils.Pair;
import org.apache.paimon.utils.ReflectionUtils;

import org.apache.paimon.shade.guava30.com.google.common.base.FinalizablePhantomReference;
import org.apache.paimon.shade.guava30.com.google.common.base.FinalizableReferenceQueue;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Options;
import org.apache.hadoop.io.IOUtils;

import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.net.URI;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;

/** Hadoop {@link FileIO}. */
public class HadoopFileIO implements FileIO, HadoopOptionsProvider {

    private static final long serialVersionUID = 1L;

    protected SerializableConfiguration hadoopConf;

    private org.apache.paimon.options.Options options;

    protected transient volatile Map<Pair<String, String>, FileSystem> fsMap;

    private final Path path;
    private Map<String, String> overrides;
    private transient ClientCleanup cleanup;

    public HadoopFileIO(Path path) {
        this.path = path;
    }

    @VisibleForTesting
    public void setFileSystem(FileSystem fs) throws IOException {
        getFileSystem(path(path), p -> fs);
    }

    @Override
    public boolean isObjectStore() {
        String scheme = path.toUri().getScheme().toLowerCase(Locale.US);
        return FileIOUtils.isObjectStore(scheme);
    }

    @Override
    public void configure(CatalogContext context) {
        this.hadoopConf = new SerializableConfiguration(context.hadoopConf());
        this.options = context.options();
    }

    @Override
    public FileIO withRuntimeContext(Map<String, String> context) {
        Map<String, String> settings =
                OptionsUtils.convertToPropertiesPrefixKey(context, HadoopJobOptions.PREFIX);
        if (settings.isEmpty() ? overrides == null : settings.equals(overrides)) {
            return this;
        }
        HadoopFileIO copy = new HadoopFileIO(path);
        copy.hadoopConf = hadoopConf;
        copy.options = options;
        copy.overrides = settings.isEmpty() ? null : settings;
        return copy;
    }

    public Configuration hadoopConf() {
        Map<String, String> settings = overrides;
        if (settings == null) {
            return hadoopConf.get();
        }
        Configuration conf = new Configuration(hadoopConf.get());
        settings.forEach(conf::set);
        return conf;
    }

    public org.apache.paimon.options.Options hadoopOptions() {
        return new org.apache.paimon.options.Options(hadoopConf());
    }

    @Override
    public org.apache.paimon.options.Options hadoopOptions(Path path, String opType) {
        return hadoopOptions();
    }

    @Override
    public SeekableInputStream newInputStream(Path path) throws IOException {
        org.apache.hadoop.fs.Path hadoopPath = path(path);
        return new HadoopSeekableInputStream(getFileSystem(hadoopPath).open(hadoopPath));
    }

    @Override
    public PositionOutputStream newOutputStream(Path path, boolean overwrite) throws IOException {
        org.apache.hadoop.fs.Path hadoopPath = path(path);
        return new HadoopPositionOutputStream(
                getFileSystem(hadoopPath).create(hadoopPath, overwrite));
    }

    @Override
    public FileStatus getFileStatus(Path path) throws IOException {
        org.apache.hadoop.fs.Path hadoopPath = path(path);
        return new HadoopFileStatus(getFileSystem(hadoopPath).getFileStatus(hadoopPath));
    }

    @Override
    public FileStatus[] listStatus(Path path) throws IOException {
        org.apache.hadoop.fs.Path hadoopPath = path(path);
        FileStatus[] statuses = new FileStatus[0];
        org.apache.hadoop.fs.FileStatus[] hadoopStatuses =
                getFileSystem(hadoopPath).listStatus(hadoopPath);
        if (hadoopStatuses != null) {
            statuses = new FileStatus[hadoopStatuses.length];
            for (int i = 0; i < hadoopStatuses.length; i++) {
                statuses[i] = new HadoopFileStatus(hadoopStatuses[i]);
            }
        }
        return statuses;
    }

    @Override
    public RemoteIterator<FileStatus> listFilesIterative(Path path, boolean recursive)
            throws IOException {
        org.apache.hadoop.fs.Path hadoopPath = path(path);
        org.apache.hadoop.fs.RemoteIterator<org.apache.hadoop.fs.LocatedFileStatus> hadoopIter =
                getFileSystem(hadoopPath).listFiles(hadoopPath, recursive);
        return new RemoteIterator<FileStatus>() {
            @Override
            public boolean hasNext() throws IOException {
                return hadoopIter.hasNext();
            }

            @Override
            public FileStatus next() throws IOException {
                org.apache.hadoop.fs.FileStatus hadoopStatus = hadoopIter.next();
                return new HadoopFileStatus(hadoopStatus);
            }
        };
    }

    @Override
    public boolean exists(Path path) throws IOException {
        org.apache.hadoop.fs.Path hadoopPath = path(path);
        return getFileSystem(hadoopPath).exists(hadoopPath);
    }

    @Override
    public boolean delete(Path path, boolean recursive) throws IOException {
        org.apache.hadoop.fs.Path hadoopPath = path(path);
        return getFileSystem(hadoopPath).delete(hadoopPath, recursive);
    }

    @Override
    public boolean mkdirs(Path path) throws IOException {
        org.apache.hadoop.fs.Path hadoopPath = path(path);
        return getFileSystem(hadoopPath).mkdirs(hadoopPath);
    }

    @Override
    public boolean rename(Path src, Path dst) throws IOException {
        org.apache.hadoop.fs.Path hadoopSrc = path(src);
        org.apache.hadoop.fs.Path hadoopDst = path(dst);
        return getFileSystem(hadoopSrc).rename(hadoopSrc, hadoopDst);
    }

    @Override
    public void overwriteFileUtf8(Path path, String content) throws IOException {
        boolean success = tryAtomicOverwriteViaRename(path, content);
        if (!success) {
            FileIO.super.overwriteFileUtf8(path, content);
        }
    }

    private org.apache.hadoop.fs.Path path(Path path) {
        return new org.apache.hadoop.fs.Path(path.toUri());
    }

    @VisibleForTesting
    FileSystem getFileSystem(org.apache.hadoop.fs.Path path) throws IOException {
        return getFileSystem(path, this::createFileSystem);
    }

    private FileSystem getFileSystem(
            org.apache.hadoop.fs.Path path,
            FunctionWithException<org.apache.hadoop.fs.Path, FileSystem, IOException> creator)
            throws IOException {
        Map<Pair<String, String>, FileSystem> map = fsMap;
        URI uri = path.toUri();
        String scheme = uri.getScheme();
        String authority = uri.getAuthority();
        Pair<String, String> key = Pair.of(scheme, authority);
        FileSystem fs = map == null ? null : map.get(key);
        if (fs == null) {
            synchronized (this) {
                if (fsMap == null) {
                    fsMap = new ConcurrentHashMap<>();
                }
                fs = fsMap.get(key);
                if (fs == null) {
                    fs = creator.apply(path);
                    fsMap.put(key, fs);
                }
            }
        }
        return fs;
    }

    protected FileSystem createFileSystem(org.apache.hadoop.fs.Path path) throws IOException {
        Configuration conf = hadoopConf.get();
        if (overrides != null || options.getBoolean(HadoopJobOptions.ISOLATE_CLIENT, false)) {
            // Hadoop's FileSystem.get cache is keyed by scheme, authority and user, not by
            // Configuration. A shared client could silently use another job's retry or
            // replication settings. Create a private client and reuse it in this FileIO's fsMap.
            if (cleanup == null) {
                cleanup = new ClientCleanup(this);
            }
            FileSystem client =
                    HadoopSecuredFileSystem.newInstance(path.toUri(), options, conf, hadoopConf());
            cleanup.clients.add(
                    client instanceof HadoopSecuredFileSystem
                            ? ((HadoopSecuredFileSystem) client).unwrap()
                            : client);
            return client;
        }
        FileSystem fileSystem = path.getFileSystem(conf);
        fileSystem = HadoopSecuredFileSystem.trySecureFileSystem(fileSystem, options, conf);
        return fileSystem;
    }

    @Override
    public synchronized void close() {
        if (cleanup != null) {
            cleanup.finalizeReferent();
            cleanup = null;
            fsMap = null;
        }
    }

    // Flink may discard serialized table copies without explicitly closing their FileIO.
    // Keep the cleanup independent of the owner, and retain the owner from open streams.
    private static final class ClientCleanup extends FinalizablePhantomReference<HadoopFileIO> {
        private static final FinalizableReferenceQueue QUEUE = new FinalizableReferenceQueue();
        private static final Set<ClientCleanup> LIVE = ConcurrentHashMap.newKeySet();
        private final Set<FileSystem> clients = ConcurrentHashMap.newKeySet();

        private ClientCleanup(HadoopFileIO owner) {
            super(owner, QUEUE);
            LIVE.add(this);
        }

        @Override
        public void finalizeReferent() {
            if (LIVE.remove(this)) {
                org.apache.paimon.utils.IOUtils.closeAllQuietly(clients);
                clients.clear();
            }
        }
    }

    private class HadoopSeekableInputStream extends SeekableInputStream {

        /**
         * Minimum amount of bytes to skip forward before we issue a seek instead of discarding
         * read.
         *
         * <p>The current value is just a magic number. In the long run, this value could become
         * configurable, but for now it is a conservative, relatively small value that should bring
         * safe improvements for small skips (e.g. in reading meta data), that would hurt the most
         * with frequent seeks.
         *
         * <p>The optimal value depends on the DFS implementation and configuration plus the
         * underlying filesystem. For now, this number is chosen "big enough" to provide
         * improvements for smaller seeks, and "small enough" to avoid disadvantages over real
         * seeks. While the minimum should be the page size, a true optimum per system would be the
         * amounts of bytes the can be consumed sequentially within the seektime. Unfortunately,
         * seektime is not constant and devices, OS, and DFS potentially also use read buffers and
         * read-ahead.
         */
        private static final int MIN_SKIP_BYTES = 1024 * 1024;

        private final FSDataInputStream in;

        private HadoopSeekableInputStream(FSDataInputStream in) {
            this.in = in;
        }

        @Override
        public void seek(long seekPos) throws IOException {
            // We do some optimizations to avoid that some implementations of distributed FS perform
            // expensive seeks when they are actually not needed.
            long delta = seekPos - getPos();

            if (delta > 0L && delta <= MIN_SKIP_BYTES) {
                // Instead of a small forward seek, we skip over the gap
                skipFully(delta);
            } else if (delta != 0L) {
                // For larger gaps and backward seeks, we do a real seek
                forceSeek(seekPos);
            } // Do nothing if delta is zero.
        }

        @Override
        public long getPos() throws IOException {
            return in.getPos();
        }

        @Override
        public int read() throws IOException {
            return in.read();
        }

        @Override
        public int read(byte[] b, int off, int len) throws IOException {
            return in.read(b, off, len);
        }

        @Override
        public void close() throws IOException {
            in.close();
        }

        /**
         * Positions the stream to the given location. In contrast to {@link #seek(long)}, this
         * method will always issue a "seek" command to the dfs and may not replace it by {@link
         * #skip(long)} for small seeks.
         *
         * <p>Notice that the underlying DFS implementation can still decide to do skip instead of
         * seek.
         *
         * @param seekPos the position to seek to.
         */
        public void forceSeek(long seekPos) throws IOException {
            in.seek(seekPos);
        }

        /**
         * Skips over a given amount of bytes in the stream.
         *
         * @param bytes the number of bytes to skip.
         */
        public void skipFully(long bytes) throws IOException {
            // hadoop's helper probes with read() before calling it EOF, because skip may return 0
            // without being at the end. The loop this replaces subtracted that 0 and asked again.
            IOUtils.skipFully(in, bytes);
        }
    }

    private class HadoopPositionOutputStream extends PositionOutputStream {

        private final FSDataOutputStream out;

        private HadoopPositionOutputStream(FSDataOutputStream out) {
            this.out = out;
        }

        @Override
        public long getPos() throws IOException {
            return out.getPos();
        }

        @Override
        public void write(int b) throws IOException {
            out.write(b);
        }

        @Override
        public void write(byte[] b) throws IOException {
            out.write(b);
        }

        @Override
        public void write(byte[] b, int off, int len) throws IOException {
            out.write(b, off, len);
        }

        @Override
        public void flush() throws IOException {
            out.hflush();
        }

        @Override
        public void close() throws IOException {
            out.close();
        }
    }

    private static class HadoopFileStatus implements FileStatus {

        private final org.apache.hadoop.fs.FileStatus status;

        private HadoopFileStatus(org.apache.hadoop.fs.FileStatus status) {
            this.status = status;
        }

        @Override
        public long getLen() {
            return status.getLen();
        }

        @Override
        public boolean isDir() {
            return status.isDirectory();
        }

        @Override
        public Path getPath() {
            return new Path(status.getPath().toUri());
        }

        @Override
        public long getModificationTime() {
            return status.getModificationTime();
        }

        @Override
        public long getAccessTime() {
            return status.getAccessTime();
        }

        @Override
        public String getOwner() {
            return status.getOwner();
        }
    }

    // ============================== extra methods ===================================

    private transient volatile AtomicReference<Method> renameMethodRef;

    public boolean tryAtomicOverwriteViaRename(Path dst, String content) throws IOException {
        org.apache.hadoop.fs.Path hadoopDst = path(dst);
        FileSystem fs = getFileSystem(hadoopDst);

        // HadoopSecuredFileSystem cannot override FileSystem's protected 3-arg rename, so
        // reflection has to find it on the file system underneath the wrapper.
        final FileSystem renameTarget;
        if (fs instanceof HadoopSecuredFileSystem) {
            renameTarget = ((HadoopSecuredFileSystem) fs).unwrap();
        } else {
            renameTarget = fs;
        }

        if (renameMethodRef == null) {
            synchronized (this) {
                if (renameMethodRef == null) {
                    Method method;
                    // Implementation in FileSystem is incorrect, not atomic, Object Storage like S3
                    // and OSS not override it
                    // DistributedFileSystem and ViewFileSystem override the rename method to public
                    // and implement correct renaming
                    try {
                        method = ReflectionUtils.getMethod(renameTarget.getClass(), "rename", 3);
                    } catch (NoSuchMethodException e) {
                        method = null;
                    }
                    renameMethodRef = new AtomicReference<>(method);
                }
            }
        }

        Method renameMethod = renameMethodRef.get();
        if (renameMethod == null) {
            return false;
        }

        boolean renameDone = false;

        // write tempPath
        Path tempPath = dst.createTempPath();
        org.apache.hadoop.fs.Path hadoopTemp = path(tempPath);
        try {
            FileIOUtils.writeUtf8AndClose(newOutputStream(tempPath, false), content);

            Options.Rename[] renameOptions = new Options.Rename[] {Options.Rename.OVERWRITE};
            if (fs instanceof HadoopSecuredFileSystem) {
                // the call has to stay inside the wrapper's doAs, or the rename runs as
                // whoever the current thread is rather than the login user
                ((HadoopSecuredFileSystem) fs)
                        .callAsLoginUser(
                                () -> {
                                    invokeRename(
                                            renameMethod,
                                            renameTarget,
                                            hadoopTemp,
                                            hadoopDst,
                                            renameOptions);
                                    return null;
                                });
            } else {
                invokeRename(renameMethod, renameTarget, hadoopTemp, hadoopDst, renameOptions);
            }
            renameDone = true;
            // TODO: this is a workaround of HADOOP-16255 - remove this when HADOOP-16255 is
            // resolved
            tryRemoveCrcFile(hadoopTemp);
            return true;
        } finally {
            if (!renameDone) {
                deleteQuietly(tempPath);
            }
        }
    }

    /**
     * Invokes the reflective 3-arg rename and translates reflective failures to {@link
     * IOException}. Inside {@link HadoopSecuredFileSystem}'s {@code doAs}, an escaping {@link
     * InvocationTargetException} is rewrapped as {@code UndeclaredThrowableException} and would
     * surface as a {@link RuntimeException}, bypassing the {@code IOException} retry in {@code
     * HintFileUtils.commitHint}.
     */
    private static void invokeRename(
            Method renameMethod,
            FileSystem renameTarget,
            org.apache.hadoop.fs.Path src,
            org.apache.hadoop.fs.Path dst,
            Options.Rename[] renameOptions)
            throws IOException {
        try {
            renameMethod.invoke(renameTarget, src, dst, renameOptions);
        } catch (InvocationTargetException | IllegalAccessException e) {
            throw new IOException(e);
        }
    }

    /** @throws IOException if a fatal exception occurs. Will try to ignore most exceptions. */
    @SuppressWarnings("CatchMayIgnoreException")
    private void tryRemoveCrcFile(org.apache.hadoop.fs.Path path) throws IOException {
        try {
            final org.apache.hadoop.fs.Path checksumFile =
                    new org.apache.hadoop.fs.Path(
                            path.getParent(), String.format(".%s.crc", path.getName()));

            FileSystem fs = getFileSystem(checksumFile);
            if (fs.exists(checksumFile)) {
                // checksum file exists, deleting it
                fs.delete(checksumFile, true); // recursive=true
            }
        } catch (Throwable t) {
            if (t instanceof VirtualMachineError
                    || t instanceof ThreadDeath
                    || t instanceof LinkageError) {
                throw t;
            }
            // else, ignore - we are removing crc file as "best-effort"
        }
    }
}
