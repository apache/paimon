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

import org.apache.paimon.annotation.Public;

import javax.annotation.Nullable;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.util.Objects;

import static org.apache.paimon.utils.Preconditions.checkArgument;

/**
 * A decoded sample range in one audio stream of a complete encoded payload.
 *
 * <p>{@code streamIndex} counts only audio streams in the container, starting at zero. Channel
 * selection is independent. Each sample frame contains one value per channel.
 *
 * <p>{@code [startSample, startSample + sampleCount)} is a half-open range of sample frames on the
 * selected stream's native playback timeline. Sample 0 is the first frame after codec and container
 * trimming (e.g., Ogg Opus pre-skip and end trimming), before any user-requested resampling. The
 * native decoded playback rate is the stream header rate for WAV and FLAC and 48 kHz for Opus.
 * Direct seeking and decoding from the beginning followed by slicing must return the same first and
 * last sample frames.
 *
 * <p>Version 1 uses little-endian integers: version byte, 64-bit magic, 32-bit UTF-8 URI length,
 * URI bytes, then five 64-bit values: payload offset, payload length, start sample, sample count,
 * and audio stream ordinal.
 */
@Public
public class AudioFrameDescriptor extends BlobDescriptor {

    private static final long serialVersionUID = 1L;
    private static final long MAGIC = 0x415544494F46524DL; // "AUDIOFRM"
    private static final byte CURRENT_VERSION = 1;
    private static final int FIXED_LENGTH =
            Byte.BYTES + Long.BYTES + Integer.BYTES + 5 * Long.BYTES;

    private final long startSample;
    private final long sampleCount;
    private final int streamIndex;

    public AudioFrameDescriptor(String uri, long offset, long length, long startSample) {
        this(uri, offset, length, startSample, 1, 0);
    }

    public AudioFrameDescriptor(
            String uri,
            long offset,
            long length,
            long startSample,
            long sampleCount,
            int streamIndex) {
        super(uri, offset, length);
        checkArgument(
                uri != null && offset >= 0 && length > 0 && offset <= Long.MAX_VALUE - length,
                "Invalid audio payload range.");
        checkArgument(startSample >= 0, "Audio start sample must be non-negative.");
        checkArgument(
                sampleCount > 0 && startSample <= Long.MAX_VALUE - sampleCount,
                "Audio sample range must be positive and must not overflow.");
        checkArgument(streamIndex >= 0, "Audio stream index must be non-negative.");
        this.sampleCount = sampleCount;
        this.streamIndex = streamIndex;
        this.startSample = startSample;
    }

    /** Number of decoded sample frames, each containing one value per channel. */
    public long sampleCount() {
        return sampleCount;
    }

    /** Zero-based index among the payload's audio streams. */
    public int streamIndex() {
        return streamIndex;
    }

    public long startSample() {
        return startSample;
    }

    /** Returns the encoded payload without the decoded sample range. */
    public BlobDescriptor payloadDescriptor() {
        return new BlobDescriptor(uri(), offset(), length());
    }

    /** Returns the audio frame carried by an exact lazy blob reference, or {@code null}. */
    public static @Nullable AudioFrameDescriptor fromBlob(@Nullable Blob blob) {
        if (blob == null || blob.getClass() != BlobRef.class) {
            return null;
        }
        BlobDescriptor descriptor = blob.toDescriptor();
        return descriptor instanceof AudioFrameDescriptor
                ? (AudioFrameDescriptor) descriptor
                : null;
    }

    /** Returns the physical audio identity carried by a frame blob, or {@code null}. */
    public static @Nullable BlobDescriptor payloadDescriptor(@Nullable Blob blob) {
        AudioFrameDescriptor frame = fromBlob(blob);
        return frame == null ? null : frame.payloadDescriptor();
    }

    @Override
    public byte[] serialize() {
        byte[] uriBytes = uri().getBytes(StandardCharsets.UTF_8);
        ByteBuffer buffer =
                ByteBuffer.allocate(FIXED_LENGTH + uriBytes.length).order(ByteOrder.LITTLE_ENDIAN);
        buffer.put(CURRENT_VERSION);
        buffer.putLong(MAGIC);
        buffer.putInt(uriBytes.length);
        buffer.put(uriBytes);
        buffer.putLong(offset());
        buffer.putLong(length());
        buffer.putLong(startSample);
        buffer.putLong(sampleCount);
        buffer.putLong(streamIndex);
        return buffer.array();
    }

    public static AudioFrameDescriptor deserialize(byte[] bytes) {
        if (bytes == null || bytes.length < FIXED_LENGTH) {
            throw invalidPayload("too short");
        }

        ByteBuffer buffer = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN);
        byte version = buffer.get();
        if (version != CURRENT_VERSION) {
            throw new UnsupportedOperationException(
                    "Expecting AudioFrameDescriptor version to be "
                            + CURRENT_VERSION
                            + ", but found "
                            + version
                            + ".");
        }
        long magic = buffer.getLong();
        if (magic != MAGIC) {
            throw invalidPayload("missing magic header");
        }
        int uriLength = buffer.getInt();
        // checked by comparison and subtraction: uriLength + 5 * Long.BYTES wraps negative
        // for a uriLength near Integer.MAX_VALUE
        if (uriLength < 0) {
            throw invalidPayload("negative URI length: " + uriLength);
        }
        if (uriLength > buffer.remaining()) {
            throw invalidPayload("URI length exceeds data size");
        }
        if (buffer.remaining() - uriLength < 5 * Long.BYTES) {
            throw invalidPayload("missing payload/sample range");
        }

        byte[] uriBytes = new byte[uriLength];
        buffer.get(uriBytes);
        String uri = new String(uriBytes, StandardCharsets.UTF_8);
        long offset = buffer.getLong();
        long length = buffer.getLong();
        long startSample = buffer.getLong();
        long sampleCount = buffer.getLong();
        long streamIndex = buffer.getLong();
        if (buffer.hasRemaining()) {
            throw invalidPayload("trailing bytes");
        }
        checkArgument(
                streamIndex >= 0 && streamIndex <= Integer.MAX_VALUE,
                "Invalid audio stream index.");
        return new AudioFrameDescriptor(
                uri, offset, length, startSample, sampleCount, (int) streamIndex);
    }

    public static boolean isAudioFrameDescriptor(byte[] bytes) {
        if (bytes == null || bytes.length < Byte.BYTES + Long.BYTES) {
            return false;
        }
        ByteBuffer buffer = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN);
        return buffer.get() == CURRENT_VERSION && buffer.getLong() == MAGIC;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof AudioFrameDescriptor)) {
            return false;
        }
        AudioFrameDescriptor that = (AudioFrameDescriptor) o;
        return startSample == that.startSample
                && sampleCount == that.sampleCount
                && streamIndex == that.streamIndex
                && payloadDescriptor().equals(that.payloadDescriptor());
    }

    @Override
    public int hashCode() {
        return Objects.hash(payloadDescriptor(), startSample, sampleCount, streamIndex);
    }

    @Override
    public String toString() {
        return "AudioFrameDescriptor{"
                + "payload="
                + payloadDescriptor()
                + ", startSample="
                + startSample
                + ", sampleCount="
                + sampleCount
                + ", streamIndex="
                + streamIndex
                + '}';
    }

    private static IllegalArgumentException invalidPayload(String message) {
        return new IllegalArgumentException("Invalid AudioFrameDescriptor data: " + message);
    }
}
