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
import org.mockito.Mockito;

import java.io.IOException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link LazySeekableInputStream}. */
class LazySeekableInputStreamTest {

    private static LazySeekableInputStream openStream() {
        return new LazySeekableInputStream(
                () -> new ByteArraySeekableStream(new byte[] {10, 20, 30, 40, 50}));
    }

    @Test
    void testPreadPreservesPosition() throws IOException {
        try (LazySeekableInputStream in = openStream()) {
            in.seek(1);
            byte[] buffer = new byte[2];
            assertThat(in.pread(2, buffer, 0, 2)).isEqualTo(2);
            assertThat(buffer).containsExactly(30, 40);
            assertThat(in.getPos()).isEqualTo(1);
            assertThat(in.read()).isEqualTo(20);
        }
    }

    @Test
    void testPreadFullyPreservesPosition() throws IOException {
        try (LazySeekableInputStream in = openStream()) {
            in.seek(1);
            byte[] buffer = new byte[2];
            in.preadFully(2, buffer, 0, 2);
            assertThat(buffer).containsExactly(30, 40);
            assertThat(in.getPos()).isEqualTo(1);
            assertThat(in.read()).isEqualTo(20);
        }
    }

    @Test
    void testPreadFullyRestoresPositionOnFailure() throws IOException {
        try (LazySeekableInputStream in = openStream()) {
            in.seek(1);
            assertThatThrownBy(() -> in.preadFully(4, new byte[2], 0, 2))
                    .isInstanceOf(IOException.class);
            assertThat(in.getPos()).isEqualTo(1);
            assertThat(in.read()).isEqualTo(20);
        }
    }

    @Test
    void testPreservesReadFailureWhenRestoreRethrowsIt() throws IOException {
        SeekableInputStream delegate = Mockito.mock(SeekableInputStream.class);
        byte[] buffer = new byte[1];
        IOException failure = new IOException("read failed");
        Mockito.when(delegate.getPos()).thenReturn(1L);
        Mockito.when(delegate.read(buffer, 0, 1)).thenThrow(failure);
        Mockito.doThrow(failure).when(delegate).seek(1);

        try (LazySeekableInputStream in = new LazySeekableInputStream(() -> delegate)) {
            assertThatThrownBy(() -> in.pread(2, buffer, 0, 1)).isSameAs(failure);
            Mockito.verify(delegate).seek(1);
        }
    }
}
