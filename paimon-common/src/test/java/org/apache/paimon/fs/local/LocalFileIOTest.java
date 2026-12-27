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

package org.apache.paimon.fs.local;

import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.FileIOTest;
import org.apache.paimon.fs.FileStatus;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.PositionOutputStream;
import org.apache.paimon.utils.OperatingSystem;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.nio.file.attribute.PosixFileAttributeView;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.Collections;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assumptions.assumeThat;

/** Tests for {@link LocalFileIO}. */
public class LocalFileIOTest {

    @TempDir java.nio.file.Path tempDir;

    @Test
    public void testAtomicOverwrite() throws Exception {
        FileIOTest.testOverwriteFileUtf8(
                new Path(tempDir.resolve("nested/tag").toUri()), LocalFileIO.create());
    }

    @Test
    public void testOverwriteWithLongFileName() throws IOException {
        assumeThat(OperatingSystem.isWindows()).isFalse();
        String name = String.join("", Collections.nCopies(220, "a"));
        Path target = new Path(tempDir.resolve(name).toUri());
        LocalFileIO io = LocalFileIO.create();
        io.overwriteFileUtf8(target, "content");
        assertThat(io.readFileUtf8(target)).isEqualTo("content");
    }

    @Test
    public void testFailedOverwriteKeepsOriginal() throws Exception {
        Path target = new Path(tempDir.resolve("tag").toUri());
        LocalFileIO.create().writeFile(target, "original", false);
        LocalFileIO failing =
                new LocalFileIO() {
                    @Override
                    public PositionOutputStream newOutputStream(Path path, boolean overwrite)
                            throws IOException {
                        try (PositionOutputStream out = super.newOutputStream(path, overwrite)) {
                            out.write('{');
                        }
                        throw new IOException("Interrupted write");
                    }
                };

        assertThatThrownBy(() -> failing.overwriteFileUtf8(target, "replacement"))
                .isInstanceOf(IOException.class)
                .hasMessage("Interrupted write");
        assertThat(failing.readFileUtf8(target)).isEqualTo("original");
        assertThat(failing.listStatus(target.getParent())).hasSize(1);
    }

    @Test
    public void testOverwritePreservesPermissions() throws Exception {
        assumeThat(Files.getFileAttributeView(tempDir, PosixFileAttributeView.class)).isNotNull();
        java.nio.file.Path file = tempDir.resolve("tag");
        Path target = new Path(file.toUri());
        LocalFileIO io = LocalFileIO.create();
        io.overwriteFileUtf8(target, "original");
        for (String mode : new String[] {"rw-------", "rw-rw----"}) {
            Files.setPosixFilePermissions(file, PosixFilePermissions.fromString(mode));
            io.overwriteFileUtf8(target, mode);
            assertThat(io.readFileUtf8(target)).isEqualTo(mode);
            assertThat(Files.getPosixFilePermissions(file))
                    .isEqualTo(PosixFilePermissions.fromString(mode));
        }
    }

    @Test
    public void testOverwriteThroughSymbolicLink() throws Exception {
        assumeThat(OperatingSystem.isWindows()).isFalse();
        java.nio.file.Path file = Files.createFile(tempDir.resolve("tag"));
        java.nio.file.Path link = Files.createSymbolicLink(tempDir.resolve("link"), file);
        LocalFileIO io = LocalFileIO.create();
        io.overwriteFileUtf8(new Path(link.toUri()), "replacement");
        assertThat(Files.isSymbolicLink(link)).isTrue();
        assertThat(io.readFileUtf8(new Path(file.toUri()))).isEqualTo("replacement");
    }

    @Test
    public void testCopy() throws Exception {
        Path srcFile = new Path(tempDir.resolve("src.txt").toUri());
        Path dstFile = new Path(tempDir.resolve("dst.txt").toUri());

        FileIO fileIO = new LocalFileIO();
        fileIO.tryToWriteAtomic(srcFile, "foobar");

        fileIO.copyFile(srcFile, dstFile, false);
        assertThat(fileIO.readFileUtf8(dstFile)).isEqualTo("foobar");
        fileIO.deleteQuietly(dstFile);

        fileIO.copyFile(srcFile, dstFile, false);
        assertThat(fileIO.readFileUtf8(dstFile)).isEqualTo("foobar");
    }

    @Test
    public void testListStatusWithColonInChildName() throws Exception {
        assumeThat(OperatingSystem.isWindows())
                .describedAs("Windows does not allow ':' in file names.")
                .isFalse();
        Files.createFile(tempDir.resolve("tag-demo:old"));
        Files.createFile(tempDir.resolve("plain.txt"));

        FileIO fileIO = new LocalFileIO();
        FileStatus[] statuses = fileIO.listStatus(new Path(tempDir.toString()));

        assertThat(statuses)
                .extracting(status -> status.getPath().getName())
                .containsExactlyInAnyOrder("tag-demo:old", "plain.txt");
    }

    @Test
    public void testTryToWriteAtomicWithBareFileName() throws Exception {
        String fileName = "paimon-local-atomic-test-" + UUID.randomUUID() + ".txt";
        Path target = new Path(fileName);
        java.nio.file.Path localTarget = Paths.get(fileName);

        FileIO fileIO = LocalFileIO.create();
        try {
            assertThat(fileIO.tryToWriteAtomic(target, "first")).isTrue();
            assertThat(fileIO.readFileUtf8(target)).isEqualTo("first");
            assertThat(fileIO.tryToWriteAtomic(target, "second")).isFalse();
            assertThat(fileIO.readFileUtf8(target)).isEqualTo("first");
        } finally {
            Files.deleteIfExists(localTarget);
        }
    }

    @Test
    public void testCopyFileWithBareFileName() throws Exception {
        Path srcFile = new Path(tempDir.resolve("src.txt").toUri());
        String dstFileName = "paimon-local-copy-test-" + UUID.randomUUID() + ".txt";
        Path dstFile = new Path(dstFileName);
        java.nio.file.Path localTarget = Paths.get(dstFileName);

        FileIO fileIO = LocalFileIO.create();
        fileIO.writeFile(srcFile, "copied-content", false);
        try {
            fileIO.copyFile(srcFile, dstFile, false);
            assertThat(fileIO.readFileUtf8(dstFile)).isEqualTo("copied-content");
        } finally {
            Files.deleteIfExists(localTarget);
        }
    }
}
