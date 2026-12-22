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

package org.apache.paimon.utils;

import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.cache.CachingFileIO;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.operation.Lock;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.file.Files;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;

/** Cross-process lock shared by snapshot publication and schema alters on local tables. */
public final class TablePublicationLock {

    private static final Map<LockKey, PublicationLock> LOCKS = new ConcurrentHashMap<>();

    private TablePublicationLock() {}

    /** True when advisory locking can synchronize processes on this table path. */
    public static boolean crossProcessPublicationLockAvailable(FileIO fileIO, Path tablePath) {
        if (asLocalFileIO(fileIO) == null) {
            return false;
        }
        String scheme = tablePath.toUri().getScheme();
        return scheme == null || "file".equals(scheme);
    }

    private static LocalFileIO asLocalFileIO(FileIO fileIO) {
        FileIO current = fileIO;
        while (current instanceof CachingFileIO) {
            current = ((CachingFileIO) current).delegate();
        }
        if (current instanceof LocalFileIO) {
            return (LocalFileIO) current;
        }
        return null;
    }

    /** Combine {@code delegate} with a publication lock when cross-process locking is available. */
    public static Lock combineWithPublicationLock(
            FileIO fileIO, Path tablePath, String branch, Lock delegate) {
        if (!crossProcessPublicationLockAvailable(fileIO, tablePath)) {
            return delegate;
        }
        return Lock.reentrant(new CombinedLock(delegate, lock(fileIO, tablePath, branch)));
    }

    public static Lock lock(FileIO fileIO, Path tablePath, String branch) {
        LocalFileIO localFileIO = asLocalFileIO(fileIO);
        if (localFileIO == null || !crossProcessPublicationLockAvailable(fileIO, tablePath)) {
            return Lock.empty();
        }
        String normalizedBranch = BranchManager.normalizeBranch(branch);
        Path lockFile = resolveLocalLockPath(localFileIO, tablePath, normalizedBranch);
        LockKey key = new LockKey(lockFile.getParent().getParent().toString());
        return LOCKS.computeIfAbsent(key, ignored -> new PublicationLock(lockFile)).asLock();
    }

    public static <T> T runWithPublicationLock(
            FileIO fileIO, Path tablePath, String branch, Callable<T> callable) throws Exception {
        return lock(fileIO, tablePath, branch).runWithLock(callable);
    }

    private static Path resolveLocalLockPath(LocalFileIO fileIO, Path tablePath, String branch) {
        Path lockPath =
                new Path(BranchManager.branchPath(tablePath, branch) + "/.publication.lock");
        return new Path("file:" + fileIO.toFile(lockPath).getAbsolutePath());
    }

    /** Branch directory on the local filesystem, normalized for lock coordination. */
    private static final class LockKey {
        private final String branchPath;

        private LockKey(String branchPath) {
            this.branchPath = branchPath;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof LockKey)) {
                return false;
            }
            LockKey lockKey = (LockKey) o;
            return branchPath.equals(lockKey.branchPath);
        }

        @Override
        public int hashCode() {
            return branchPath.hashCode();
        }
    }

    /** Re-entrant process lock backed by a local advisory file lock. */
    private static final class PublicationLock {
        private final Path lockFile;
        private final java.util.concurrent.locks.ReentrantLock processLock =
                new java.util.concurrent.locks.ReentrantLock();
        private final ThreadLocal<Integer> nesting = ThreadLocal.withInitial(() -> 0);
        private final ThreadLocal<FileLock> fileLock = new ThreadLocal<>();
        private final ThreadLocal<RandomAccessFile> lockFileHandle = new ThreadLocal<>();

        private PublicationLock(Path lockFile) {
            this.lockFile = lockFile;
        }

        private Lock asLock() {
            return new Lock() {
                @Override
                public AutoCloseable acquire() throws Exception {
                    int level = nesting.get();
                    if (level > 0) {
                        nesting.set(level + 1);
                        return () -> release();
                    }
                    processLock.lock();
                    try {
                        acquireCrossProcess();
                        nesting.set(1);
                        return () -> release();
                    } catch (Exception | Error e) {
                        processLock.unlock();
                        throw e;
                    }
                }

                @Override
                public void close() {}

                private void release() throws Exception {
                    int level = nesting.get();
                    if (level <= 0) {
                        throw new IllegalStateException(
                                "publication lock released without being acquired");
                    }
                    if (level > 1) {
                        nesting.set(level - 1);
                        return;
                    }
                    try {
                        releaseCrossProcess();
                    } finally {
                        nesting.set(0);
                        processLock.unlock();
                    }
                }
            };
        }

        private void acquireCrossProcess() throws IOException {
            java.nio.file.Path local = java.nio.file.Paths.get(lockFile.toUri());
            Files.createDirectories(local.getParent());
            RandomAccessFile file = new RandomAccessFile(local.toFile(), "rw");
            FileChannel channel = file.getChannel();
            FileLock acquired = channel.lock();
            lockFileHandle.set(file);
            fileLock.set(acquired);
        }

        private void releaseCrossProcess() throws IOException {
            FileLock acquired = fileLock.get();
            if (acquired == null) {
                return;
            }
            try {
                acquired.release();
            } finally {
                acquired.channel().close();
                RandomAccessFile file = lockFileHandle.get();
                if (file != null) {
                    file.close();
                }
                fileLock.remove();
                lockFileHandle.remove();
            }
        }
    }

    private static final class CombinedLock implements Lock {
        private final Lock first;
        private final Lock second;

        private CombinedLock(Lock first, Lock second) {
            this.first = first;
            this.second = second;
        }

        @Override
        public AutoCloseable acquire() throws Exception {
            AutoCloseable firstScope = first.acquire();
            try {
                AutoCloseable secondScope = second.acquire();
                return () -> {
                    Throwable failure = null;
                    try {
                        secondScope.close();
                    } catch (Exception e) {
                        failure = e;
                        throw e;
                    } finally {
                        try {
                            firstScope.close();
                        } catch (Exception e) {
                            if (failure != null && failure != e) {
                                failure.addSuppressed(e);
                            }
                            if (failure == null) {
                                throw e;
                            }
                        }
                    }
                };
            } catch (Exception | Error e) {
                Lock.release(firstScope, e instanceof Exception ? (Exception) e : null);
                throw e;
            }
        }

        @Override
        public void ensureValid() {
            first.ensureValid();
            second.ensureValid();
        }

        @Override
        public void close() throws Exception {
            first.close();
            second.close();
        }
    }
}
