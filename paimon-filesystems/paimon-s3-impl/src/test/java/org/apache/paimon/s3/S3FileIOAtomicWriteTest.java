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

    @ParameterizedTest
    @ValueSource(strings = {"snapshot/snapshot-42", "schema/schema-7"})
    void testAtomicWritePreservesFirstMetadataFile(String key) throws IOException {
        Path path = new Path(TABLE_PATH + key);
        ConditionalFileSystem fs = new ConditionalFileSystem(path);
        String first = "{\"writer\":\"first\"}";
        String second = "{\"writer\":\"second\"}";

        assertThat(fileIO(fs).tryToWriteAtomic(path, first)).isTrue();
        assertThat(fileIO(fs).tryToWriteAtomic(path, second)).isFalse();
        assertThat(fs.content).isEqualTo(first);
    }

    @Test
    void testAtomicWriteFallsBackWhenConditionalCreateIsUnavailable(@TempDir java.nio.file.Path dir)
            throws IOException {
        java.nio.file.Path target = dir.resolve("schema-7");
        try (FileSystem fs = FileSystem.newInstanceLocal(new Configuration())) {
            assertThat(fileIO(fs).tryToWriteAtomic(new Path(target.toUri()), "schema")).isTrue();
        }
        assertThat(new String(Files.readAllBytes(target), UTF_8)).isEqualTo("schema");
    }

    @Test
    void testAtomicWritePropagatesConditionalRequestConflict() {
        Path path = new Path(TABLE_PATH + "snapshot/snapshot-42");
        ConditionalFileSystem fs = new ConditionalFileSystem(path);
        IOException failure =
                new AWSBadRequestException(
                        "Conditional write failed", s3Error(409, "ConditionalRequestConflict"));
        fs.closeFailure = failure;

        assertThatThrownBy(() -> fileIO(fs).tryToWriteAtomic(path, "snapshot")).isSameAs(failure);
        assertThat(fs.content).isNull();
    }

    @Test
    void testAtomicWriteAbortsAfterPartialWriteFailure() {
        Path path = new Path(TABLE_PATH + "snapshot/snapshot-42");
        ConditionalFileSystem fs = new ConditionalFileSystem(path);
        IOException failure = new IOException("Buffer write failed");
        fs.writeFailure = failure;

        assertThatThrownBy(() -> fileIO(fs).tryToWriteAtomic(path, "snapshot")).isSameAs(failure);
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
            throw new AssertionError(
                    "Expected conditional creation of " + finalPath + ", got create(" + path + ")");
        }

        @Override
        public boolean delete(org.apache.hadoop.fs.Path path, boolean recursive) {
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
