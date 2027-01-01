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

package org.apache.paimon.table;

import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.PositionOutputStream;
import org.apache.paimon.fs.ResolvingFileIO;
import org.apache.paimon.fs.cache.CachingFileIO;
import org.apache.paimon.fs.hadoop.HadoopFileIO;
import org.apache.paimon.options.Options;
import org.apache.paimon.utils.FileType;
import org.apache.paimon.utils.InstantiationUtil;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.RawLocalFileSystem;
import org.apache.hadoop.util.Progressable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.Map;

import static java.util.Collections.singletonMap;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;

/** Checks the open and create calls made by job-scoped clients. */
class HdfsOptionsTest {
    private static final Path PATH = new Path("hdfs://write-options-test/table");
    private static final String RETRIES = "dfs.client.block.write.retries";

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testJobOptions(boolean wrapped) throws Exception {
        Configuration conf = new Configuration(false);
        conf.setClass("fs.hdfs.impl", RecordingFileSystem.class, FileSystem.class);
        conf.setInt(RETRIES, 4);
        FileIO io =
                wrapped
                        ? new CachingFileIO(new ResolvingFileIO(), null, EnumSet.of(FileType.DATA))
                        : new HadoopFileIO(PATH);
        io.configure(CatalogContext.create(new Options(), conf));
        FileIO catalog = io;
        io = catalog.withRuntimeContext(singletonMap("hadoop.dfs.replication", "2"));
        try (FileSystem shared = FileSystem.get(PATH.toUri(), conf)) {
            io.newOutputStream(PATH, false).close();
            RecordingFileSystem original = RecordingFileSystem.last;
            assertThat(original).isNotSameAs(shared);
            assertThat(RecordingFileSystem.last.replication).isEqualTo((short) 2);

            Map<String, String> overrides = new HashMap<>();
            overrides.put("hadoop.dfs.replication", "3");
            overrides.put("hadoop." + RETRIES, "9");
            overrides.put("hadoop.io.file.buffer.size", "65536");
            overrides.put("hadoop.fs.test.mixedCase", "8");
            overrides.put("hadoop.dfs.client.socket-timeout", "29000");
            FileIO copy = InstantiationUtil.clone(catalog.withRuntimeContext(overrides));
            copy.newInputStream(PATH).close();
            RecordingFileSystem scoped = RecordingFileSystem.last;
            assertThat(scoped).isNotSameAs(original).isNotSameAs(shared);
            assertThat(scoped.getConf().getInt("dfs.client.socket-timeout", -1)).isEqualTo(29000);
            assertThat(scoped.bufferSize).isEqualTo(65536);
            try (PositionOutputStream out = copy.newOutputStream(PATH, false)) {
                out.write(1);
                assertThat(RecordingFileSystem.last).isSameAs(scoped);
                assertThat(RecordingFileSystem.last.replication).isEqualTo((short) 3);
                assertThat(RecordingFileSystem.last.getConf().getInt(RETRIES, -1)).isEqualTo(9);
                assertThat(RecordingFileSystem.last.bufferSize).isEqualTo(65536);
                assertThat(RecordingFileSystem.last.getConf().get("fs.test.mixedCase"))
                        .isEqualTo("8");
                assertThat(RecordingFileSystem.last.getConf().get("dfs.client.socket-timeout"))
                        .isEqualTo("29000");
                assertThat(RecordingFileSystem.last.closed).isFalse();
            }
            assertThat(scoped.closed).isFalse();
            assertThatThrownBy(() -> copy.newOutputStream(new Path(PATH, "fail"), false))
                    .isInstanceOf(IOException.class)
                    .hasMessage("create failed");
            assertThat(scoped.closed).isFalse();

            io.newOutputStream(PATH, false).close();
            assertThat(RecordingFileSystem.last).isSameAs(original);
            assertThat(RecordingFileSystem.last.replication).isEqualTo((short) 2);
            assertThat(RecordingFileSystem.last.closed).isFalse();
            assertThat(conf.getInt(RETRIES, -1)).isEqualTo(4);
            assertThat(conf.get("fs.test.mixedCase")).isNull();
            FileIO reset = copy.withRuntimeContext(java.util.Collections.emptyMap());
            assertThat(scoped.closed).isFalse();
            reset.newOutputStream(PATH, false).close();
            assertThat(RecordingFileSystem.last).isSameAs(shared);
            copy.close();
            assertThat(scoped.closed).isTrue();
            assertThat(original.closed).isFalse();
            io.close();
            assertThat(original.closed).isTrue();
            assertThat(((RecordingFileSystem) shared).closed).isFalse();
        }
    }

    /** Hadoop instantiates this class through the test's fs.hdfs.impl. */
    public static class RecordingFileSystem extends RawLocalFileSystem {
        private static RecordingFileSystem last;
        private short replication;
        private boolean closed;
        private int bufferSize;

        @Override
        public short getDefaultReplication(org.apache.hadoop.fs.Path path) {
            return (short) getConf().getInt("dfs.replication", 1);
        }

        @Override
        public boolean exists(org.apache.hadoop.fs.Path path) {
            return true;
        }

        @Override
        public FSDataInputStream open(org.apache.hadoop.fs.Path path, int bufferSize) {
            last = this;
            this.bufferSize = bufferSize;
            return mock(FSDataInputStream.class);
        }

        @Override
        public FSDataOutputStream create(
                org.apache.hadoop.fs.Path path,
                boolean overwrite,
                int bufferSize,
                short replication,
                long blockSize,
                Progressable progress)
                throws IOException {
            last = this;
            this.replication = replication;
            this.bufferSize = bufferSize;
            if (path.getName().equals("fail")) {
                throw new IOException("create failed");
            }
            return new FSDataOutputStream(new ByteArrayOutputStream(), null);
        }

        @Override
        public void close() throws IOException {
            closed = true;
            super.close();
        }
    }
}
