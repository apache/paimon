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

package org.apache.paimon.oss;

import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.ReadBufferIOException;
import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.fs.hadoop.HadoopFileIO;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.aliyun.oss.AliyunOSSFileSystem;
import org.apache.hadoop.fs.aliyun.oss.AliyunOSSFileSystemStore;
import org.apache.hadoop.fs.aliyun.oss.AliyunOSSInputStream;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.util.Arrays;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** Tests for Aliyun OSS read buffer failures at both file system boundaries. */
class OSSReadBufferExceptionTest {

    private final Path path = new Path("oss://bucket/file");
    private final AliyunOSSFileSystem fs = mock(AliyunOSSFileSystem.class);
    private final OSSFileIO io =
            new OSSFileIO() {
                @Override
                protected AliyunOSSFileSystem createFileSystem(org.apache.hadoop.fs.Path path) {
                    return fs;
                }
            };

    @Test
    void interruptedOpenLosesBothFlagAndCause() throws Exception {
        CountDownLatch submitted = new CountDownLatch(1);
        ExecutorService executor = mock(ExecutorService.class);
        // Keep the task queued so the opener waits on the buffer condition, not its lock.
        doAnswer(
                        invocation -> {
                            submitted.countDown();
                            return null;
                        })
                .when(executor)
                .execute(any());
        when(fs.open(any(org.apache.hadoop.fs.Path.class)))
                .thenAnswer(
                        invocation -> openStream(executor, mock(AliyunOSSFileSystemStore.class)));

        FutureTask<Void> open =
                new FutureTask<>(
                        () -> {
                            assertThatThrownBy(() -> io.newInputStream(path))
                                    .isInstanceOf(ReadBufferIOException.class)
                                    .cause()
                                    .isExactlyInstanceOf(IOException.class)
                                    .hasMessage("Null IO stream")
                                    .hasNoCause();
                            assertThat(Thread.currentThread().isInterrupted()).isFalse();
                            return null;
                        });
        Thread opener = new Thread(open);
        opener.start();
        try {
            assertThat(submitted.await(10, TimeUnit.SECONDS)).isTrue();
            opener.interrupt();
            open.get(10, TimeUnit.SECONDS);
        } finally {
            opener.interrupt();
        }
    }

    @Test
    void failedReadAheadIsTranslatedByBothAdapters() throws Exception {
        ExecutorService executor = mock(ExecutorService.class);
        doAnswer(
                        invocation -> {
                            invocation.<Runnable>getArgument(0).run();
                            return null;
                        })
                .when(executor)
                .execute(any());
        AliyunOSSFileSystemStore store = mock(AliyunOSSFileSystemStore.class);
        // A null result from retrieve makes the reader task set STATUS.ERROR for the next part.
        when(store.retrieve("file", 0, 0))
                .thenAnswer(invocation -> new ByteArrayInputStream(new byte[] {1}));
        when(fs.open(any(org.apache.hadoop.fs.Path.class)))
                .thenAnswer(invocation -> openStream(executor, store));
        HadoopFileIO hadoop = new HadoopFileIO(path);
        hadoop.setFileSystem(fs);
        for (FileIO adapter : Arrays.asList(io, hadoop)) {
            try (SeekableInputStream stream = adapter.newInputStream(path)) {
                assertThat(stream.read()).isOne();
                assertThatThrownBy(stream::read).isInstanceOf(ReadBufferIOException.class);
            }
            try (SeekableInputStream stream = adapter.newInputStream(path)) {
                assertThatThrownBy(() -> stream.read(new byte[2]))
                        .isInstanceOf(ReadBufferIOException.class);
            }
            try (SeekableInputStream stream = adapter.newInputStream(path)) {
                assertThatThrownBy(() -> stream.seek(2)).isInstanceOf(ReadBufferIOException.class);
            }
            try (SeekableInputStream stream = adapter.newInputStream(path)) {
                assertThatThrownBy(() -> stream.seek(2L << 20))
                        .isInstanceOf(ReadBufferIOException.class);
            }
        }
        assertThat(Thread.currentThread().isInterrupted()).isFalse();
    }

    @Test
    void unrelatedFailureWithSameMessageIsUnchanged() throws Exception {
        IOException failure = new IOException("Null IO stream");
        when(fs.open(any(org.apache.hadoop.fs.Path.class))).thenThrow(failure);
        assertThatThrownBy(() -> io.newInputStream(path)).isSameAs(failure);
    }

    private static FSDataInputStream openStream(
            ExecutorService executor, AliyunOSSFileSystemStore store) throws IOException {
        Configuration conf = new Configuration(false);
        conf.setLong("fs.oss.multipart.download.size", 1);
        return new FSDataInputStream(
                new AliyunOSSInputStream(conf, executor, 1, store, "file", 3L << 20, null));
    }
}
