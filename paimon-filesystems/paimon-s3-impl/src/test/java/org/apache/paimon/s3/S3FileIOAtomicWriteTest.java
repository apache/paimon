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
import org.apache.hadoop.fs.s3a.RemoteFileChangedException;
import org.apache.hadoop.fs.s3a.S3AFileSystem;
import org.apache.hadoop.fs.s3a.impl.CreateFileBuilder;
import org.apache.hadoop.util.Progressable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import software.amazon.awssdk.awscore.exception.AwsErrorDetails;
import software.amazon.awssdk.awscore.exception.AwsServiceException;
import software.amazon.awssdk.services.s3.model.S3Exception;

import java.io.ByteArrayOutputStream;
import java.io.IOException;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.apache.hadoop.fs.Options.CreateFileOptionKeys.FS_OPTION_CREATE_CONDITIONAL_OVERWRITE;
import static org.apache.hadoop.fs.s3a.Constants.FS_S3A_CONDITIONAL_CREATE_ENABLED;
import static org.assertj.core.api.Assertions.assertThat;

class S3FileIOAtomicWriteTest {

    @ParameterizedTest
    @ValueSource(strings = {"snapshot/snapshot-42", "schema/schema-7"})
    void testAtomicWritePreservesFirstMetadataFile(String key) throws IOException {
        Path path = new Path("s3a://bucket/warehouse/table/" + key);
        ConditionalFileSystem fs = new ConditionalFileSystem(path);
        String first = "{\"writer\":\"first\"}";
        String second = "{\"writer\":\"second\"}";

        assertThat(fileIO(fs).tryToWriteAtomic(path, first)).isTrue();
        assertThat(fileIO(fs).tryToWriteAtomic(path, second)).isFalse();
        assertThat(fs.content).isEqualTo(first);
    }

    private static S3FileIO fileIO(S3AFileSystem fs) {
        return new S3FileIO() {
            @Override
            protected S3AFileSystem getFileSystem(org.apache.hadoop.fs.Path path) {
                return fs;
            }
        };
    }

    private static final class ConditionalFileSystem extends S3AFileSystem {

        private final org.apache.hadoop.fs.Path finalPath;
        private String content;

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
            return new FSDataOutputStream(
                    new ByteArrayOutputStream() {
                        @Override
                        public void close() throws IOException {
                            if (exists) {
                                AwsServiceException error =
                                        S3Exception.builder()
                                                .statusCode(412)
                                                .awsErrorDetails(
                                                        AwsErrorDetails.builder()
                                                                .errorCode("PreconditionFailed")
                                                                .build())
                                                .build();
                                throw new RemoteFileChangedException(
                                        path.toString(), "create", "Object already exists", error);
                            }
                            content = new String(toByteArray(), UTF_8);
                        }
                    },
                    null);
        }
    }
}
