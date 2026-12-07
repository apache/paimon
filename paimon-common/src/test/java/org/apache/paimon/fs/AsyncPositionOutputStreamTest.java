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

import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.apache.paimon.utils.CommonTestUtils.waitUtil;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class AsyncPositionOutputStreamTest {

    @Test
    public void testHugeWriteByteArray() throws IOException {
        ByteArrayPositionOutputStream result = new ByteArrayPositionOutputStream();
        AsyncPositionOutputStream out = new AsyncPositionOutputStream(result);
        int len = 10 * 1024;
        ByteArrayOutputStream expected = new ByteArrayOutputStream(len);
        ThreadLocalRandom rnd = ThreadLocalRandom.current();
        for (int i = 0; i < len; i++) {
            byte[] bytes = new byte[rnd.nextInt(20)];
            rnd.nextBytes(bytes);
            expected.write(bytes);
            out.write(bytes);
        }
        out.close();

        assertThat(result.out.toByteArray()).isEqualTo(expected.toByteArray());
    }

    @Test
    public void testHugeWriteByte() throws IOException {
        ByteArrayPositionOutputStream result = new ByteArrayPositionOutputStream();
        AsyncPositionOutputStream out = new AsyncPositionOutputStream(result);
        int len = 64 * 1024 + 20;
        ByteArrayOutputStream expected = new ByteArrayOutputStream(len);
        ThreadLocalRandom rnd = ThreadLocalRandom.current();
        for (int i = 0; i < len; i++) {
            int b = rnd.nextInt();
            expected.write(b);
            out.write(b);
        }
        out.close();

        assertThat(result.out.toByteArray()).isEqualTo(expected.toByteArray());
    }

    @Test
    public void testNormal() throws IOException {
        ByteArrayPositionOutputStream byteOut = new ByteArrayPositionOutputStream();
        AsyncPositionOutputStream out = new AsyncPositionOutputStream(byteOut);
        out.write(1);
        out.write(new byte[] {2, 3});
        out.write(new byte[] {3, 4, 5}, 1, 1);
        out.close();
        assertThat(byteOut.out.toByteArray()).isEqualTo(new byte[] {1, 2, 3, 4});
    }

    @Test
    public void testGetPos() throws IOException {
        AsyncPositionOutputStream out =
                new AsyncPositionOutputStream(new ByteArrayPositionOutputStream());
        out.write(new byte[] {1, 2, 3});
        assertThat(out.getPos()).isEqualTo(3);
        out.write(new byte[] {5, 6, 7});
        assertThat(out.getPos()).isEqualTo(6);
    }

    @Test
    public void testFlush() throws IOException {
        ByteArrayPositionOutputStream byteOut =
                new ByteArrayPositionOutputStream() {
                    @Override
                    public void write(byte[] b) throws IOException {
                        try {
                            Thread.sleep(100);
                            super.write(b);
                        } catch (InterruptedException e) {
                            throw new RuntimeException(e);
                        }
                    }
                };
        AsyncPositionOutputStream out = new AsyncPositionOutputStream(byteOut);
        out.write(new byte[] {1, 2, 3});
        out.write(new byte[] {5, 6, 7});
        out.flush();
        assertThat(byteOut.getPos()).isEqualTo(6);

        out.write(new byte[] {8, 9});

        // test repeat flush
        out.flush();
        out.flush();
        assertThat(byteOut.getPos()).isEqualTo(8);

        out.close();
    }

    @Test
    public void testFlushWithException() throws IOException {
        String msg = "your exception!";
        ByteArrayPositionOutputStream byteOut =
                new ByteArrayPositionOutputStream() {
                    @Override
                    public void write(byte[] b, int off, int len) {
                        try {
                            Thread.sleep(100);
                        } catch (InterruptedException e) {
                            throw new RuntimeException(e);
                        }
                        throw new RuntimeException(msg);
                    }
                };
        AsyncPositionOutputStream out = new AsyncPositionOutputStream(byteOut);
        out.write(new byte[] {5, 6, 7});
        assertThatThrownBy(out::flush).hasMessage(msg);
    }

    @Test
    public void testClose() throws IOException {
        ByteArrayPositionOutputStream byteOut =
                new ByteArrayPositionOutputStream() {
                    @Override
                    public void write(byte[] b) throws IOException {
                        try {
                            Thread.sleep(100);
                            super.write(b);
                        } catch (InterruptedException e) {
                            throw new RuntimeException(e);
                        }
                    }
                };
        AsyncPositionOutputStream out = new AsyncPositionOutputStream(byteOut);
        out.write(new byte[] {1, 2, 3});
        out.write(new byte[] {5, 6, 7});
        out.close();
        assertThat(byteOut.getPos()).isEqualTo(6);
    }

    @Test
    public void testThrowException() throws IOException {
        String msg = "your exception!";
        ByteArrayPositionOutputStream out =
                new ByteArrayPositionOutputStream() {
                    @Override
                    public void write(byte[] b, int off, int len) {
                        throw new RuntimeException(msg);
                    }
                };

        AsyncPositionOutputStream asyncOut = new AsyncPositionOutputStream(out);
        asyncOut.write(new byte[] {1, 2, 3});
        assertThatThrownBy(asyncOut::close).hasMessageContaining(msg);
        assertThat(out.closed).isTrue();
    }

    @Test
    public void testCloseFlushThrowsException() throws Exception {
        AsyncPositionOutputStream asyncPositionOutputStream =
                new AsyncPositionOutputStream(new ByteArrayPositionOutputStream());
        asyncPositionOutputStream.close();
        assertThatCode(asyncPositionOutputStream::flush).hasMessage("Already closed");
    }

    @Test
    public void testInterruptedFlushSkipsQueuedStorageFlush() throws Exception {
        CountDownLatch writing = new CountDownLatch(1);
        CountDownLatch releaseWrite = new CountDownLatch(1);
        CountDownLatch releaseFlush = new CountDownLatch(1);
        AtomicBoolean storageFlushed = new AtomicBoolean();
        ByteArrayPositionOutputStream storage =
                new ByteArrayPositionOutputStream() {
                    @Override
                    public void write(byte[] b, int off, int len) {
                        writing.countDown();
                        try {
                            releaseWrite.await();
                        } catch (InterruptedException e) {
                            throw new RuntimeException(e);
                        }
                        super.write(b, off, len);
                    }

                    @Override
                    public void flush() throws IOException {
                        storageFlushed.set(true);
                        try {
                            releaseFlush.await();
                        } catch (InterruptedException e) {
                            throw new IOException(e);
                        }
                        super.flush();
                    }
                };
        AsyncPositionOutputStream out = new AsyncPositionOutputStream(storage);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        CountDownLatch returned = new CountDownLatch(1);
        Thread flusher =
                new Thread(
                        () -> {
                            try {
                                out.flush();
                            } catch (Throwable e) {
                                failure.set(e);
                            } finally {
                                returned.countDown();
                            }
                        });
        CountDownLatch cleaned = new CountDownLatch(1);
        try {
            out.write(new byte[AsyncPositionOutputStream.BUFFER_SIZE + 1]);
            assertThat(writing.await(10, TimeUnit.SECONDS)).isTrue();
            flusher.start();
            // Only two buffers are in use: this wait is for the queued flush event's latch.
            waitUtil(
                    () -> flusher.getState() == Thread.State.TIMED_WAITING,
                    Duration.ofSeconds(10),
                    Duration.ofMillis(10));
            flusher.interrupt();
            assertThat(returned.await(10, TimeUnit.SECONDS)).isTrue();
            assertThat(failure.get()).hasCauseInstanceOf(InterruptedException.class);
            out.closeQuietly(cleaned::countDown);
            releaseWrite.countDown();
            assertThat(cleaned.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(storageFlushed).isFalse();
        } finally {
            releaseWrite.countDown();
            releaseFlush.countDown();
            flusher.interrupt();
            flusher.join(10000);
            out.closeQuietly(cleaned::countDown);
            assertThat(cleaned.await(10, TimeUnit.SECONDS)).isTrue();
        }
    }

    @Test
    public void testInterruptedWriteFailsStream() throws Exception {
        ByteArrayPositionOutputStream byteOut = new ByteArrayPositionOutputStream();
        AsyncPositionOutputStream out = new AsyncPositionOutputStream(byteOut);
        Thread.currentThread().interrupt();
        try {
            // a cancelled writer, such as an interrupted compaction, must stop writing
            assertThatThrownBy(() -> out.write(new byte[AsyncPositionOutputStream.BUFFER_SIZE + 1]))
                    .hasCauseInstanceOf(InterruptedException.class);
        } finally {
            Thread.interrupted();
        }
        // the worker has stopped without the data, so later calls must fail, not drop it or hang
        assertThatThrownBy(out::close).hasCauseInstanceOf(InterruptedException.class);
        assertThat(byteOut.closeCompleted.await(10, TimeUnit.SECONDS)).isTrue();
        assertThat(byteOut.closed).isTrue();
        assertThatThrownBy(out::flush).hasCauseInstanceOf(InterruptedException.class);
    }

    private static class ByteArrayPositionOutputStream extends PositionOutputStream {

        private final ByteArrayOutputStream out;

        private boolean closed;
        private final CountDownLatch closeCompleted = new CountDownLatch(1);

        private ByteArrayPositionOutputStream() {
            this.out = new ByteArrayOutputStream();
        }

        @Override
        public long getPos() {
            return out.size();
        }

        @Override
        public void write(int b) {
            out.write(b);
        }

        @Override
        public void write(byte[] b) throws IOException {
            out.write(b);
        }

        @Override
        public void write(byte[] b, int off, int len) {
            out.write(b, off, len);
        }

        @Override
        public void flush() throws IOException {
            out.flush();
        }

        @Override
        public void close() throws IOException {
            out.close();
            closed = true;
            closeCompleted.countDown();
        }
    }
}
