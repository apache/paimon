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

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.util.Arrays;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

/** Tests for {@link OffsetSeekableInputStream}. */
public class OffsetSeekableInputStreamTest {

    private byte[] testData;
    private ByteArraySeekableStream wrapped;

    @BeforeEach
    public void setUp() {
        testData = new byte[20];
        for (int i = 0; i < testData.length; i++) {
            testData[i] = (byte) i;
        }
        wrapped = new ByteArraySeekableStream(testData);
    }

    @Test
    public void testSequentialStreamSeek() throws IOException {
        try (SeekableInputStream stream =
                SeekableInputStream.wrap(new ByteArrayInputStream(testData))) {
            assertThat(stream.read()).isZero();
            stream.seek(5);
            stream.seek(5);
            assertThat(stream.read()).isEqualTo(5);
            assertThatThrownBy(() -> stream.seek(4))
                    .isInstanceOf(UnsupportedOperationException.class);
            assertThatThrownBy(() -> stream.seek(testData.length + 1))
                    .isInstanceOf(EOFException.class);
            assertThat(stream.getPos()).isEqualTo(testData.length);
        }
    }

    @Test
    public void testConstructor() throws IOException {
        long offset = 5;
        long length = 10;
        try (OffsetSeekableInputStream stream =
                new OffsetSeekableInputStream(wrapped, offset, length)) {
            assertThat(wrapped.getPos()).isEqualTo(offset);
            assertThat(stream.getPos()).isZero();
        }
    }

    @Test
    public void testGetPosAndSeek() throws IOException {
        long offset = 5;
        long length = 10;
        try (OffsetSeekableInputStream stream =
                new OffsetSeekableInputStream(wrapped, offset, length)) {
            stream.seek(3);
            assertThat(stream.getPos()).isEqualTo(3);
            assertThat(wrapped.getPos()).isEqualTo(offset + 3);

            stream.seek(length);
            assertThat(stream.getPos()).isEqualTo(length);
            assertThat(wrapped.getPos()).isEqualTo(offset + length);

            stream.seek(0);
            assertThat(stream.getPos()).isZero();
            assertThat(wrapped.getPos()).isEqualTo(offset);
        }
    }

    @Test
    public void testReadSingleByte() throws IOException {
        long offset = 5;
        long length = 10;
        try (OffsetSeekableInputStream stream =
                new OffsetSeekableInputStream(wrapped, offset, length)) {
            assertThat(stream.read()).isEqualTo(testData[5]);
            assertThat(stream.getPos()).isEqualTo(1);
            assertThat(wrapped.getPos()).isEqualTo(offset + 1);

            stream.seek(length - 1);
            assertThat(stream.read()).isEqualTo(testData[(int) (offset + length - 1)]);
            assertThat(stream.getPos()).isEqualTo(length);
        }
    }

    @Test
    public void testReadSingleByteAtEnd() throws IOException {
        long offset = 5;
        long length = 10;
        try (OffsetSeekableInputStream stream =
                new OffsetSeekableInputStream(wrapped, offset, length)) {
            stream.seek(length);
            assertThat(stream.read()).isEqualTo(-1);
        }
    }

    @Test
    public void testReadByteArray() throws IOException {
        long offset = 5;
        long length = 10;
        try (OffsetSeekableInputStream stream =
                new OffsetSeekableInputStream(wrapped, offset, length)) {
            byte[] buffer = new byte[5];
            int bytesRead = stream.read(buffer, 0, 5);

            assertThat(bytesRead).isEqualTo(5);
            assertThat(buffer).containsExactly(Arrays.copyOfRange(testData, 5, 10));
            assertThat(stream.getPos()).isEqualTo(5);
            assertThat(wrapped.getPos()).isEqualTo(offset + 5);
        }
    }

    @Test
    public void testReadByteArrayHittingEnd() throws IOException {
        long offset = 5;
        long length = 10;
        try (OffsetSeekableInputStream stream =
                new OffsetSeekableInputStream(wrapped, offset, length)) {
            stream.seek(7);
            byte[] buffer = new byte[5]; // Request more than available
            int bytesRead = stream.read(buffer, 0, 5);

            assertThat(bytesRead).isEqualTo(3); // Only 3 bytes should be read (10 - 7)
            byte[] expected = new byte[5];
            System.arraycopy(testData, 12, expected, 0, 3);
            assertThat(buffer).isEqualTo(expected);
            assertThat(stream.getPos()).isEqualTo(length);
            assertThat(wrapped.getPos()).isEqualTo(offset + length);
        }
    }

    @Test
    public void testReadByteArrayAtEnd() throws IOException {
        long offset = 5;
        long length = 10;
        try (OffsetSeekableInputStream stream =
                new OffsetSeekableInputStream(wrapped, offset, length)) {
            stream.seek(length);
            byte[] buffer = new byte[5];
            int bytesRead = stream.read(buffer, 0, 5);
            assertThat(bytesRead).isEqualTo(-1);
        }
    }

    @Test
    public void testReadByteArrayPastEnd() throws IOException {
        long offset = 5;
        long length = 10;
        try (OffsetSeekableInputStream stream =
                new OffsetSeekableInputStream(wrapped, offset, length)) {
            stream.seek(length + 1);
            assertThat(stream.read(new byte[5], 0, 5)).isEqualTo(-1);
        }
    }

    @Test
    public void testReadZeroLength() throws IOException {
        long offset = 5;
        long length = 10;
        byte[] buffer = new byte[5];
        try (OffsetSeekableInputStream stream =
                new OffsetSeekableInputStream(wrapped, offset, length)) {
            assertThat(stream.read(buffer, 0, 0)).isZero();

            stream.seek(length);
            assertThat(stream.read(buffer, 0, 0)).isZero();

            stream.seek(length + 1);
            assertThat(stream.read(buffer, 0, 0)).isZero();
        }
    }

    @Test
    public void testInvalidReadArguments() throws IOException {
        long offset = 5;
        long length = 10;
        byte[] buffer = new byte[5];
        try (OffsetSeekableInputStream stream =
                new OffsetSeekableInputStream(wrapped, offset, length)) {
            stream.seek(length);

            assertThatThrownBy(() -> stream.read(null, 0, 1))
                    .isInstanceOf(NullPointerException.class);
            assertThatThrownBy(() -> stream.read(buffer, -1, 1))
                    .isInstanceOf(IndexOutOfBoundsException.class);
            assertThatThrownBy(() -> stream.read(buffer, 0, -1))
                    .isInstanceOf(IndexOutOfBoundsException.class);
            assertThatThrownBy(() -> stream.read(buffer, buffer.length + 1, 0))
                    .isInstanceOf(IndexOutOfBoundsException.class);
            assertThatThrownBy(() -> stream.read(buffer, 1, buffer.length))
                    .isInstanceOf(IndexOutOfBoundsException.class);
        }
    }

    @Test
    public void testClose() throws IOException {
        SeekableInputStream mockStream = mock(SeekableInputStream.class);
        OffsetSeekableInputStream offsetStream = new OffsetSeekableInputStream(mockStream, 0, 10);
        offsetStream.close();
        verify(mockStream, times(1)).close();
    }

    @Test
    public void testConstructorSeekFailureClosesWrapped() throws IOException {
        SeekableInputStream mockStream = mock(SeekableInputStream.class);
        org.mockito.Mockito.doThrow(new IOException("seek failed")).when(mockStream).seek(5);
        assertThatThrownBy(() -> new OffsetSeekableInputStream(mockStream, 5, 10))
                .isInstanceOf(IOException.class);
        verify(mockStream, times(1)).close();
    }

    @Test
    public void testReadWithUnlimitedLength() throws IOException {
        long offset = 5;
        long length = -1; // Unlimited length
        try (OffsetSeekableInputStream stream =
                new OffsetSeekableInputStream(wrapped, offset, length)) {
            // Should be able to read beyond the original testData length
            byte[] buffer = new byte[10];
            int bytesRead = stream.read(buffer, 0, 10);

            assertThat(bytesRead).isEqualTo(10);
            assertThat(buffer).containsExactly(Arrays.copyOfRange(testData, 5, 15));
            assertThat(stream.getPos()).isEqualTo(10);
        }
    }
}
