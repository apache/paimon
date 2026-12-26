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
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.options.Options;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.InOrder;
import org.mockito.Mockito;

import java.io.File;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.nio.channels.ClosedByInterruptException;
import java.nio.file.AccessDeniedException;
import java.nio.file.DirectoryNotEmptyException;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.StandardCopyOption;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantLock;

import static org.apache.paimon.utils.Preconditions.checkState;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;

/** Test static methods and methods with default implementations of {@link FileIO}. */
public class FileIOTest {

    @TempDir java.nio.file.Path tempDir;

    @Test
    public void testGuardedWritePreservesAtomicOverride() throws IOException {
        FileIO fileIO = Mockito.mock(FileIO.class, Mockito.CALLS_REAL_METHODS);
        Path target = new Path(tempDir.resolve("target").toUri());
        Mockito.doReturn(true).when(fileIO).tryToWriteAtomic(target, "content");
        Runnable guard = Mockito.mock(Runnable.class);
        assertThat(fileIO.tryToWriteAtomic(target, "content", guard)).isTrue();
        InOrder order = Mockito.inOrder(guard, fileIO);
        order.verify(guard).run();
        order.verify(fileIO).tryToWriteAtomic(target, "content");
    }

    @Test
    public void testAtomicWritePreservesFlushFailure() throws IOException {
        FileIO fileIO = Mockito.spy(LocalFileIO.create());
        Path target = new Path(tempDir.resolve("target").toUri());
        PositionOutputStream out = Mockito.mock(PositionOutputStream.class);
        IOException failure = new IOException("flush failed");
        Mockito.doReturn(out).when(fileIO).newOutputStream(Mockito.any(), Mockito.eq(false));
        Mockito.doThrow(failure).when(out).flush();
        Mockito.doThrow(failure).when(out).close();

        assertThatThrownBy(() -> fileIO.tryToWriteAtomic(target, "content")).isSameAs(failure);
        Mockito.verify(out).close();
        Mockito.verify(fileIO, Mockito.never()).rename(Mockito.any(), Mockito.any());
        assertThat(fileIO.exists(target)).isFalse();
    }

    @Test
    public void testWriteFileWithNullOutputStream() throws IOException {
        FileIO fileIO = Mockito.spy(LocalFileIO.create());
        Path target = new Path(tempDir.resolve("target").toUri());
        Mockito.doReturn(null).when(fileIO).newOutputStream(target, false);

        assertThatThrownBy(() -> fileIO.writeFile(target, "content", false))
                .isInstanceOf(NullPointerException.class)
                .satisfies(e -> assertThat(e.getSuppressed()).isEmpty());
    }

    @Test
    public void testDefaultOverwritePreservesFlushFailure() throws IOException {
        FileIO fileIO = Mockito.spy(LocalFileIO.create());
        Path target = new Path(tempDir.resolve("target").toUri());
        PositionOutputStream out = Mockito.mock(PositionOutputStream.class);
        IOException failure = new IOException("flush failed");
        Mockito.doReturn(out).when(fileIO).newOutputStream(target, true);
        Mockito.doThrow(failure).when(out).flush();
        Mockito.doThrow(failure).when(out).close();

        assertThatThrownBy(() -> fileIO.overwriteFileUtf8(target, "content")).isSameAs(failure);
        Mockito.verify(out).close();
    }

    @Test
    public void testWriteFileSuppressesDistinctCloseFailure() throws IOException {
        FileIO fileIO = Mockito.spy(LocalFileIO.create());
        Path target = new Path(tempDir.resolve("target").toUri());
        PositionOutputStream out = Mockito.mock(PositionOutputStream.class);
        IOException failure = new IOException("flush failed");
        IOException closeFailure = new IOException("close failed");
        Mockito.doReturn(out).when(fileIO).newOutputStream(target, false);
        Mockito.doThrow(failure).when(out).flush();
        Mockito.doThrow(closeFailure).when(out).close();

        assertThatThrownBy(() -> fileIO.writeFile(target, "content", false))
                .isSameAs(failure)
                .satisfies(e -> assertThat(e.getSuppressed()).containsExactly(closeFailure));
    }

    @Test
    public void testReadFileUtf8PropagatesInterruptedRead() throws IOException {
        FileIO fileIO = Mockito.spy(LocalFileIO.create());
        Path file = new Path(tempDir.resolve("file").toUri());
        fileIO.writeFile(file, "content", false);
        InterruptedIOException interrupted = new InterruptedIOException("Interrupted");
        Mockito.doAnswer(
                        invocation -> {
                            fileIO.deleteQuietly(file);
                            throw interrupted;
                        })
                .when(fileIO)
                .newInputStream(file);
        Mockito.clearInvocations(fileIO);

        assertThatThrownBy(() -> fileIO.readFileUtf8(file)).isSameAs(interrupted);
        Mockito.verify(fileIO, Mockito.never()).exists(file);

        Path closed = new Path(tempDir.resolve("closed").toUri());
        fileIO.writeFile(closed, "content", false);
        ClosedByInterruptException closedByInterrupt = new ClosedByInterruptException();
        Mockito.doAnswer(
                        invocation -> {
                            fileIO.deleteQuietly(closed);
                            throw closedByInterrupt;
                        })
                .when(fileIO)
                .newInputStream(closed);

        assertThatThrownBy(() -> fileIO.readFileUtf8(closed)).isSameAs(closedByInterrupt);
    }

    @Test
    public void testReadFileUtf8KeepsReadFailureReusedByExistenceCheck() throws IOException {
        FileIO fileIO = Mockito.spy(LocalFileIO.create());
        Path file = new Path(tempDir.resolve("file").toUri());
        fileIO.writeFile(file, "content", false);
        IOException failure = new IOException("Cached failure");
        Mockito.doThrow(failure).when(fileIO).newInputStream(file);
        Mockito.doThrow(failure).when(fileIO).exists(file);

        assertThatThrownBy(() -> fileIO.readFileUtf8(file))
                .isSameAs(failure)
                .satisfies(e -> assertThat(e.getSuppressed()).isEmpty());
    }

    @Test
    public void testReadFileUtf8ReportsFileDeletedDuringReadAsNotFound() throws IOException {
        FileIO fileIO = Mockito.spy(LocalFileIO.create());
        Path file = new Path(tempDir.resolve("file").toUri());
        fileIO.writeFile(file, "content", false);
        IOException readFailure = new IOException("404 Not Found");
        Mockito.doAnswer(
                        invocation -> {
                            fileIO.deleteQuietly(file);
                            throw readFailure;
                        })
                .when(fileIO)
                .newInputStream(file);

        assertThatThrownBy(() -> fileIO.readFileUtf8(file))
                .isInstanceOf(FileNotFoundException.class)
                .hasCause(readFailure);
    }

    @Test
    public void testReadFileUtf8KeepsReadFailureOfExistingFile() throws IOException {
        FileIO fileIO = Mockito.spy(LocalFileIO.create());
        Path file = new Path(tempDir.resolve("file").toUri());
        fileIO.writeFile(file, "content", false);
        IOException readFailure = new IOException("Read failure");
        Mockito.doThrow(readFailure).when(fileIO).newInputStream(file);

        assertThatThrownBy(() -> fileIO.readFileUtf8(file)).isSameAs(readFailure);
    }

    @Test
    public void testReadFileUtf8KeepsReadFailureWhenExistenceCheckFails() throws IOException {
        FileIO fileIO = Mockito.spy(LocalFileIO.create());
        Path file = new Path(tempDir.resolve("file").toUri());
        fileIO.writeFile(file, "content", false);
        IOException readFailure = new IOException("Read failure");
        Mockito.doThrow(readFailure).when(fileIO).newInputStream(file);
        IOException checkFailure = new IOException("Exists failure");
        Mockito.doThrow(checkFailure).when(fileIO).exists(file);

        assertThatThrownBy(() -> fileIO.readFileUtf8(file))
                .isSameAs(readFailure)
                .satisfies(e -> assertThat(e.getSuppressed()).containsExactly(checkFailure));

        IOException secondReadFailure = new IOException("Read failure");
        Mockito.doThrow(secondReadFailure).when(fileIO).newInputStream(file);
        RuntimeException uncheckedCheckFailure = new RuntimeException("Exists failure");
        Mockito.doThrow(uncheckedCheckFailure).when(fileIO).exists(file);

        assertThatThrownBy(() -> fileIO.readFileUtf8(file))
                .isSameAs(secondReadFailure)
                .satisfies(
                        e -> assertThat(e.getSuppressed()).containsExactly(uncheckedCheckFailure));
    }

    @Test
    public void testRequireOptions() throws IOException {
        Options options = new Options();

        try {
            FileIO.get(
                    new Path("require-options://" + tempDir.toString()),
                    CatalogContext.create(options));
            Assertions.fail();
        } catch (UnsupportedSchemeException e) {
            assertThat(e.getSuppressed()[0])
                    .hasMessageContaining("Missing required options are:\n\nRequire1\nreQuire2");
        }

        options.set("Re-quire1", "dummy");
        options.set("reQuire2", "dummy");
        FileIO fileIO =
                FileIO.get(
                        new Path("require-options://" + tempDir.toString()),
                        CatalogContext.create(options));
        assertThat(fileIO).isInstanceOf(RequireOptionsFileIOLoader.MyFileIO.class);
    }

    @Test
    public void testGetKeepsUncheckedFailuresOfLoaders() {
        RuntimeException preferFailure =
                new RuntimeException(
                        new ClassNotFoundException(
                                "Class org.apache.hadoop.fs.s3a.S3AFileSystem not found"));
        IOException fallbackFailure = new IOException("The specified bucket does not exist");
        CatalogContext context =
                CatalogContext.create(
                        new Options(),
                        new FailingFileIOLoader(preferFailure),
                        new FailingFileIOLoader(fallbackFailure));

        assertThatThrownBy(() -> FileIO.get(new Path("failing-scheme://bucket/path"), context))
                .isInstanceOf(UnsupportedSchemeException.class)
                .hasMessageContaining(
                        "First error: java.lang.ClassNotFoundException: "
                                + "Class org.apache.hadoop.fs.s3a.S3AFileSystem not found")
                .satisfies(
                        e -> {
                            assertThat(e.getSuppressed()[0])
                                    .isInstanceOf(IOException.class)
                                    .hasMessageContaining("FailingFileIOLoader cannot access path")
                                    .hasCause(preferFailure);
                            assertThat(e.getSuppressed()).contains(fallbackFailure);
                        });
    }

    @Test
    public void testCopy() throws Exception {
        Path srcFile = new Path(tempDir.resolve("src.txt").toUri());
        Path dstFile = new Path(tempDir.resolve("dst.txt").toUri());

        FileIO fileIO = new DummyFileIO();
        fileIO.tryToWriteAtomic(srcFile, "foobar");

        fileIO.copyFile(srcFile, dstFile, true);
        assertThat(fileIO.readFileUtf8(dstFile)).isEqualTo("foobar");
        fileIO.deleteQuietly(dstFile);

        fileIO.copyFile(srcFile, dstFile, true);
        assertThat(fileIO.readFileUtf8(dstFile)).isEqualTo("foobar");
    }

    public static void testOverwriteFileUtf8(Path file, FileIO fileIO) throws InterruptedException {
        AtomicReference<Exception> exception = new AtomicReference<>();
        final int max = 10;

        Thread writeThread =
                new Thread(
                        () -> {
                            for (int i = 0; i <= max; i++) {
                                try {
                                    fileIO.overwriteFileUtf8(file, "" + i);
                                    Thread.sleep(100);
                                } catch (Exception e) {
                                    exception.set(e);
                                    return;
                                }
                            }
                        });

        Thread readThread =
                new Thread(
                        () -> {
                            while (true) {
                                try {
                                    Optional<String> ret = fileIO.readOverwrittenFileUtf8(file);
                                    if (!ret.isPresent()) {
                                        continue;
                                    }

                                    int value = Integer.parseInt(ret.get());
                                    if (value == max) {
                                        return;
                                    }
                                } catch (Exception e) {
                                    exception.set(e);
                                    return;
                                }
                            }
                        });

        writeThread.start();
        readThread.start();

        writeThread.join();
        readThread.join();

        assertThat(exception.get()).isNull();
    }

    @Test
    public void testListStatusIterative() throws IOException {
        Files.createFile(tempDir.resolve("file"));
        Files.createFile(Files.createDirectory(tempDir.resolve("dir")).resolve("nested"));

        RemoteIterator<FileStatus> entries =
                LocalFileIO.create().listStatusIterative(new Path(tempDir.toUri()));
        List<FileStatus> statuses = new ArrayList<>();
        while (entries.hasNext()) {
            statuses.add(entries.next());
        }
        assertThat(statuses)
                .extracting(
                        s -> s.getPath().getName(), FileStatus::isDir, FileStatus::getStorageClass)
                .containsExactlyInAnyOrder(tuple("file", false, null), tuple("dir", true, null));
    }

    @Test
    public void testListFiles() throws Exception {
        Path fileA = new Path(tempDir.resolve("a").toUri());
        Path dirB = new Path(tempDir.resolve("b").toUri());
        Path fileBC = new Path(tempDir.resolve("b/c").toUri());

        FileIO fileIO = new LocalFileIO();
        fileIO.writeFile(fileA, "fileA", false);
        fileIO.mkdirs(dirB);
        fileIO.writeFile(fileBC, "fileBC", false);

        {
            // if listing non-recursively, file "a" is the only file in the top level directory
            FileStatus[] statuses = fileIO.listFiles(new Path(tempDir.toUri()), false);
            assertThat(statuses.length).isEqualTo(1);
            assertThat(statuses[0].getPath()).isEqualTo(fileA);
        }

        {
            // if listing recursively, file "a" and "b/c" should be listed, directory "b" should be
            // omitted
            FileStatus[] statuses = fileIO.listFiles(new Path(tempDir.toUri()), true);
            assertThat(statuses.length).isEqualTo(2);
            statuses =
                    Arrays.stream(statuses)
                            .sorted(Comparator.comparing(FileStatus::getPath))
                            .toArray(FileStatus[]::new);
            assertThat(statuses[0].getPath()).isEqualTo(fileA);
            assertThat(statuses[1].getPath()).isEqualTo(fileBC);
        }
    }

    @Test
    public void testStorageTypeToString() {
        assertThat(StorageType.STANDARD.toString()).isEqualTo("Standard");
        assertThat(StorageType.ARCHIVE.toString()).isEqualTo("Archive");
        assertThat(StorageType.COLD_ARCHIVE.toString()).isEqualTo("ColdArchive");
    }

    @Test
    public void testDefaultArchiveUnsupported() {
        FileIO fileIO = new DummyFileIO();
        Path path = new Path(tempDir.resolve("archive-file").toUri());

        assertThatThrownBy(() -> fileIO.archive(path, StorageType.ARCHIVE))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining(DummyFileIO.class.getName())
                .hasMessageContaining("archive");

        assertThatThrownBy(() -> fileIO.restoreArchive(path, Duration.ofDays(1)))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining(DummyFileIO.class.getName())
                .hasMessageContaining("restore archive");

        assertThatThrownBy(() -> fileIO.unarchive(path, StorageType.STANDARD))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining(DummyFileIO.class.getName())
                .hasMessageContaining("unarchive");
    }

    /** A {@link FileIO} on local filesystem to test various default implementations. */
    private static class DummyFileIO implements FileIO {
        private static final ReentrantLock RENAME_LOCK = new ReentrantLock();

        @Override
        public boolean isObjectStore() {
            throw new UnsupportedOperationException();
        }

        @Override
        public void configure(CatalogContext context) {
            throw new UnsupportedOperationException();
        }

        @Override
        public SeekableInputStream newInputStream(Path path) throws FileNotFoundException {
            return new LocalFileIO.LocalSeekableInputStream(toFile(path));
        }

        @Override
        public PositionOutputStream newOutputStream(Path path, boolean overwrite)
                throws IOException {
            if (exists(path) && !overwrite) {
                throw new FileAlreadyExistsException("File already exists: " + path);
            }

            Path parent = path.getParent();
            if (parent != null && !mkdirs(parent)) {
                throw new IOException("Mkdirs failed to create " + parent);
            }

            return new LocalFileIO.LocalPositionOutputStream(toFile(path));
        }

        @Override
        public FileStatus getFileStatus(Path path) throws IOException {
            return new LocalFileIO().getFileStatus(path);
        }

        @Override
        public FileStatus[] listStatus(Path path) throws IOException {
            return new LocalFileIO().listStatus(path);
        }

        @Override
        public boolean exists(Path path) {
            return toFile(path).exists();
        }

        @Override
        public boolean delete(Path path, boolean recursive) throws IOException {
            File file = toFile(path);
            if (file.isFile()) {
                return file.delete();
            } else if ((!recursive) && file.isDirectory()) {
                File[] containedFiles = file.listFiles();
                if (containedFiles == null) {
                    throw new IOException(
                            "Directory " + file + " does not exist or an I/O error occurred");
                } else if (containedFiles.length != 0) {
                    throw new IOException("Directory " + file + " is not empty");
                }
            }

            return delete(file);
        }

        private boolean delete(final File f) {
            if (f.isDirectory()) {
                final File[] files = f.listFiles();
                if (files != null) {
                    for (File file : files) {
                        final boolean del = delete(file);
                        if (!del) {
                            return false;
                        }
                    }
                }
            } else {
                return f.delete();
            }

            // Now directory is empty
            return f.delete();
        }

        @Override
        public boolean mkdirs(Path path) throws IOException {
            return mkdirsInternal(toFile(path));
        }

        private boolean mkdirsInternal(File file) throws IOException {
            if (file.isDirectory()) {
                return true;
            } else if (file.exists() && !file.isDirectory()) {
                // Important: The 'exists()' check above must come before the 'isDirectory()' check
                // to
                //            be safe when multiple parallel instances try to create the directory

                // exists and is not a directory -> is a regular file
                throw new FileAlreadyExistsException(file.getAbsolutePath());
            } else {
                File parent = file.getParentFile();
                return (parent == null || mkdirsInternal(parent))
                        && (file.mkdir() || file.isDirectory());
            }
        }

        @Override
        public boolean rename(Path src, Path dst) throws IOException {
            File srcFile = toFile(src);
            File dstFile = toFile(dst);
            File dstParent = dstFile.getParentFile();
            dstParent.mkdirs();
            try {
                RENAME_LOCK.lock();
                if (dstFile.exists()) {
                    return false;
                }
                Files.move(srcFile.toPath(), dstFile.toPath(), StandardCopyOption.ATOMIC_MOVE);
                return true;
            } catch (NoSuchFileException
                    | AccessDeniedException
                    | DirectoryNotEmptyException
                    | SecurityException e) {
                return false;
            } finally {
                RENAME_LOCK.unlock();
            }
        }

        private File toFile(Path path) {
            // remove scheme
            String localPath = path.toUri().getPath();
            checkState(localPath != null, "Cannot convert a null path to File");

            if (localPath.length() == 0) {
                return new File(".");
            }

            return new File(localPath);
        }
    }

    /** A {@link FileIOLoader} whose {@link FileIO} fails the access check with a given failure. */
    private static class FailingFileIOLoader implements FileIOLoader {

        private static final long serialVersionUID = 1L;

        private final Exception failure;

        private FailingFileIOLoader(Exception failure) {
            this.failure = failure;
        }

        @Override
        public String getScheme() {
            return "failing-scheme";
        }

        @Override
        public FileIO load(Path path) {
            return new LocalFileIO() {
                @Override
                public boolean exists(Path path) throws IOException {
                    if (failure instanceof IOException) {
                        throw (IOException) failure;
                    }
                    throw (RuntimeException) failure;
                }
            };
        }
    }
}
