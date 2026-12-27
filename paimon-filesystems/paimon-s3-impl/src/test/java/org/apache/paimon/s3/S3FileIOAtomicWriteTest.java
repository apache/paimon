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

package org.apache.paimon.s3;

import org.apache.paimon.fs.Path;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.s3a.AWSBadRequestException;
import org.apache.hadoop.fs.s3a.RemoteFileChangedException;
import org.apache.hadoop.fs.s3a.S3AFileSystem;
import org.apache.hadoop.fs.s3a.impl.CreateFileBuilder;
import org.apache.hadoop.util.Progressable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import software.amazon.awssdk.awscore.exception.AwsErrorDetails;
import software.amazon.awssdk.awscore.exception.AwsServiceException;
import software.amazon.awssdk.services.s3.model.S3Exception;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.file.Files;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.apache.hadoop.fs.Options.CreateFileOptionKeys.FS_OPTION_CREATE_CONDITIONAL_OVERWRITE;
import static org.apache.hadoop.fs.s3a.Constants.FS_S3A_CONDITIONAL_CREATE_ENABLED;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class S3FileIOAtomicWriteTest {

    private static final String TABLE_PATH = "s3a://bucket/warehouse/table/";

    @Test
    void testSnapshotWritePreservesFirstWriter() throws IOException {
        Path path = new Path(TABLE_PATH + "snapshot/snapshot-42");
        ConditionalFileSystem fs = new ConditionalFileSystem(path);
        String first = "{\"writer\":\"first\"}";
        String second = "{\"writer\":\"second\"}";

        assertThat(fileIO(fs).tryToWriteSnapshot(path, first)).isTrue();
        assertThat(fileIO(fs).tryToWriteSnapshot(path, second)).isFalse();
        assertThat(fs.content).isEqualTo(first);
    }

    @ParameterizedTest
    @ValueSource(strings = {"schema/schema-0", "schema/schema-1"})
    void testAtomicWriteStagesSchemaBeforeRename(String key) throws IOException {
        Path path = new Path(TABLE_PATH + key);
        ConditionalFileSystem fs = new ConditionalFileSystem(path);

        assertThat(fileIO(fs).tryToWriteAtomic(path, "schema")).isTrue();
        assertThat(fs.temporaryPath).isNotNull();
        assertThat(fs.content).isEqualTo("schema");
    }

    @ParameterizedTest
    @ValueSource(strings = {"schema/schema-0", "schema/schema-1"})
    void testAtomicWriteLeavesSchemaUnpublishedAfterTemporaryUploadFails(String key) {
        Path path = new Path(TABLE_PATH + key);
        ConditionalFileSystem fs = new ConditionalFileSystem(path);
        IOException failure = new IOException("Temporary upload failed");
        fs.temporaryUploadFailure = failure;

        assertThatThrownBy(() -> fileIO(fs).tryToWriteAtomic(path, "schema")).isSameAs(failure);
        assertThat(fs.temporaryPath).isNotNull();
        assertThat(fs.temporaryContent).isNull();
        assertThat(fs.content).isNull();
    }

    @Test
    void testSnapshotWriteFallsBackWhenConditionalCreateIsUnavailable(
            @TempDir java.nio.file.Path dir) throws IOException {
        java.nio.file.Path target = dir.resolve("snapshot-42");
        try (FileSystem fs = FileSystem.newInstanceLocal(new Configuration())) {
            assertThat(fileIO(fs).tryToWriteSnapshot(new Path(target.toUri()), "snapshot"))
                    .isTrue();
        }
        assertThat(new String(Files.readAllBytes(target), UTF_8)).isEqualTo("snapshot");
    }

    @Test
    void testSnapshotWritePropagatesConditionalRequestConflict() {
        Path path = new Path(TABLE_PATH + "snapshot/snapshot-42");
        ConditionalFileSystem fs = new ConditionalFileSystem(path);
        IOException failure =
                new AWSBadRequestException(
                        "Conditional write failed", s3Error(409, "ConditionalRequestConflict"));
        fs.closeFailure = failure;

        assertThatThrownBy(() -> fileIO(fs).tryToWriteSnapshot(path, "snapshot")).isSameAs(failure);
        assertThat(fs.content).isNull();
    }

    @Test
    void testSnapshotWriteAbortsAfterPartialWriteFailure() {
        Path path = new Path(TABLE_PATH + "snapshot/snapshot-42");
        ConditionalFileSystem fs = new ConditionalFileSystem(path);
        IOException failure = new IOException("Buffer write failed");
        fs.writeFailure = failure;

        assertThatThrownBy(() -> fileIO(fs).tryToWriteSnapshot(path, "snapshot")).isSameAs(failure);
        assertThat(fs.aborted).isTrue();
        assertThat(fs.content).isNull();
    }

    private static AwsServiceException s3Error(int status, String code) {
        return S3Exception.builder()
                .statusCode(status)
                .awsErrorDetails(AwsErrorDetails.builder().errorCode(code).build())
                .build();
    }

    private static S3FileIO fileIO(FileSystem fs) {
        return new S3FileIO() {
            @Override
            protected FileSystem getFileSystem(org.apache.hadoop.fs.Path path) {
                return fs;
            }
        };
    }

    private static final class ConditionalFileSystem extends S3AFileSystem {

        private final org.apache.hadoop.fs.Path finalPath;
        private String content;
        private org.apache.hadoop.fs.Path temporaryPath;
        private String temporaryContent;
        private IOException temporaryUploadFailure;
        private IOException writeFailure;
        private IOException closeFailure;
        private boolean aborted;

        private ConditionalFileSystem(Path finalPath) {
            setConf(new Configuration(false));
            this.finalPath = new org.apache.hadoop.fs.Path(finalPath.toUri());
        }

        @Override
        public boolean hasPathCapability(org.apache.hadoop.fs.Path path, String capability) {
            return FS_OPTION_CREATE_CONDITIONAL_OVERWRITE.equals(capability)
                    || FS_S3A_CONDITIONAL_CREATE_ENABLED.equals(capability);
        }

        @Override
        public CreateFileBuilder createFile(org.apache.hadoop.fs.Path path) {
            return new CreateFileBuilder(this, path, this::openConditionalStream) {
                @Override
                public FSDataOutputStream build() throws IOException {
                    assertThat(getMandatoryKeys()).contains(FS_OPTION_CREATE_CONDITIONAL_OVERWRITE);
                    return super.build();
                }
            }.create().overwrite(true);
        }

        @Override
        public FSDataOutputStream create(org.apache.hadoop.fs.Path path, boolean overwrite) {
            assertThat(path.getParent()).isEqualTo(finalPath.getParent());
            assertThat(path.getName()).startsWith("." + finalPath.getName() + ".");
            assertThat(overwrite).isFalse();
            temporaryPath = path;
            ByteArrayOutputStream buffer = new ByteArrayOutputStream();
            return new FSDataOutputStream(buffer, null) {
                @Override
                public void close() throws IOException {
                    temporaryContent = new String(buffer.toByteArray(), UTF_8);
                    if (temporaryUploadFailure != null) {
                        throw temporaryUploadFailure;
                    }
                }
            };
        }

        @Override
        public boolean rename(org.apache.hadoop.fs.Path src, org.apache.hadoop.fs.Path dst) {
            assertThat(src).isEqualTo(temporaryPath);
            assertThat(dst).isEqualTo(finalPath);
            assertThat(temporaryContent).isNotNull();
            assertThat(content).isNull();
            content = temporaryContent;
            temporaryContent = null;
            return true;
        }

        @Override
        public boolean delete(org.apache.hadoop.fs.Path path, boolean recursive) {
            assertThat(path).isEqualTo(temporaryPath);
            temporaryContent = null;
            return true;
        }

        private FSDataOutputStream openConditionalStream(
                org.apache.hadoop.fs.Path path,
                Progressable progress,
                CreateFileBuilder.CreateFileOptions options) {
            assertThat(path).isEqualTo(finalPath);
            assertThat(options.isConditionalOverwrite()).isTrue();
            boolean exists = content != null;
            ByteArrayOutputStream buffer = new ByteArrayOutputStream();
            return new FSDataOutputStream(buffer, null) {
                @Override
                public synchronized void write(byte[] bytes, int offset, int length)
                        throws IOException {
                    if (writeFailure != null) {
                        super.write(bytes, offset, 1);
                        throw writeFailure;
                    }
                    super.write(bytes, offset, length);
                }

                @Override
                public void close() throws IOException {
                    if (aborted) {
                        return;
                    }
                    if (closeFailure != null) {
                        throw closeFailure;
                    }
                    if (exists) {
                        throw new RemoteFileChangedException(
                                path.toString(),
                                "create",
                                "Object already exists",
                                s3Error(412, "PreconditionFailed"));
                    }
                    content = new String(buffer.toByteArray(), UTF_8);
                }

                @Override
                public AbortableResult abort() {
                    aborted = true;
                    return new AbortableResult() {
                        @Override
                        public boolean alreadyClosed() {
                            return false;
                        }

                        @Override
                        public IOException anyCleanupException() {
                            return null;
                        }
                    };
                }
            };
        }
    }
}
