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

package org.apache.paimon.data;

import org.apache.paimon.utils.IOUtils;

import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class AudioFrameDescriptorTest {
    @Test
    void roundTripPreservesSampleRange() {
        AudioFrameDescriptor frame =
                new AudioFrameDescriptor("s3://bucket/声音.flac", 7, 99, 96000, 48000, 1);
        assertThat(BlobDescriptor.deserialize(frame.serialize())).isEqualTo(frame);
        assertThat(BlobDescriptor.isSerializedDescriptor(frame.serialize())).isTrue();
        assertThat(frame.payloadDescriptor()).isEqualTo(new BlobDescriptor(frame.uri(), 7, 99));
        assertThat(new AudioFrameDescriptor("audio", 0, 10, 5).sampleCount()).isOne();
        assertThat(new AudioFrameDescriptor("audio", 0, 10, 5).streamIndex()).isZero();
    }

    @Test
    void crossLanguageDescriptorFixture() throws Exception {
        String fixture =
                new String(
                                IOUtils.readFully(
                                        getClass()
                                                .getClassLoader()
                                                .getResourceAsStream(
                                                        "org/apache/paimon/data/audio-frame-descriptor-v1.hex"),
                                        true),
                                StandardCharsets.UTF_8)
                        .replaceAll("(?m)^#.*$", "")
                        .replaceAll("\\s", "");
        byte[] expected = new byte[fixture.length() / 2];
        for (int i = 0; i < expected.length; i++) {
            expected[i] = (byte) Integer.parseInt(fixture.substring(i * 2, i * 2 + 2), 16);
        }
        AudioFrameDescriptor frame =
                new AudioFrameDescriptor("s3://bucket/声音.flac", 7, 99, 96000, 48000, 1);
        assertThat(frame.serialize()).isEqualTo(expected);
        assertThat(AudioFrameDescriptor.deserialize(expected)).isEqualTo(frame);
    }

    @Test
    void rejectsInvalidSampleRanges() {
        assertThatThrownBy(() -> new AudioFrameDescriptor("x", 0, 1, -1))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new AudioFrameDescriptor("x", 0, 1, 0, 0, 0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new AudioFrameDescriptor("x", 0, 1, Long.MAX_VALUE, 1, 0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new AudioFrameDescriptor("x", 0, 1, 0, 1, -1))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void rejectsMalformedDescriptors() {
        byte[] bytes = new AudioFrameDescriptor("x", 0, 1, 0).serialize();
        assertThatThrownBy(
                        () ->
                                AudioFrameDescriptor.deserialize(
                                        Arrays.copyOf(bytes, bytes.length - 1)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(
                        () ->
                                AudioFrameDescriptor.deserialize(
                                        Arrays.copyOf(bytes, bytes.length + 1)))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("trailing");
        byte[] invalid = bytes.clone();
        ByteBuffer.wrap(invalid).order(ByteOrder.LITTLE_ENDIAN).putInt(9, Integer.MAX_VALUE);
        assertThatThrownBy(() -> AudioFrameDescriptor.deserialize(invalid))
                .isInstanceOf(IllegalArgumentException.class);
        byte[] track = bytes.clone();
        ByteBuffer.wrap(track)
                .order(ByteOrder.LITTLE_ENDIAN)
                .putLong(track.length - 8, Long.MAX_VALUE);
        assertThatThrownBy(() -> AudioFrameDescriptor.deserialize(track))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
