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

package org.apache.paimon.format.blob;

import org.apache.paimon.data.AudioFrameDescriptor;
import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.memory.BytesUtils;
import org.apache.paimon.utils.DeltaVarintCompressor;
import org.apache.paimon.utils.IOUtils;
import org.apache.paimon.utils.RoaringBitmap32;
import org.apache.paimon.utils.VarLengthIntUtils;

import javax.annotation.Nullable;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Iterator;
import java.util.zip.CRC32;

/**
 * Validated payload and sample-span indexes of an audio pack.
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
 */
public class AudioFileMeta {
    private final long[] lengths;
    private final long[] offsets;
    private final long[] spanEnds;
    private final long[] references;
    private final long[] streamIndexes;
    private final long[] firstSamples;
    private final long[] sampleCounts;
    private final long[] strides;
    private final int rowCount;
    private final @Nullable RoaringBitmap32 selection;

    public AudioFileMeta(SeekableInputStream in, long fileSize, @Nullable RoaringBitmap32 selection)
            throws IOException {
        if (fileSize < AudioFormatWriter.FILE_FOOTER_LENGTH) {
            throw corrupt("file is smaller than its footer");
        }
        long footerStart = fileSize - AudioFormatWriter.FILE_FOOTER_LENGTH;
        // Fetch the footer and small indexes in one tail read.
        byte[] tail = new byte[(int) Math.min(fileSize, 8192)];
        in.seek(fileSize - tail.length);
        IOUtils.readFully(in, tail);
        int footer = tail.length - AudioFormatWriter.FILE_FOOTER_LENGTH;
        if (BytesUtils.getInt(tail, footer + 8) != AudioFormatWriter.MAGIC_NUMBER) {
            throw corrupt("invalid footer magic");
        }
        if (tail[footer + 12] != AudioFormatWriter.VERSION) {
            throw corrupt("unsupported version " + tail[footer + 12]);
        }
        int total = BytesUtils.getInt(tail, footer);
        if (total < Integer.BYTES || total > footerStart) {
            throw corrupt("invalid metadata length");
        }
        long indexStart = footerStart - total;
        byte[] bytes = new byte[total];
        int missing = Math.max(0, total - footer);
        if (missing > 0) {
            in.seek(indexStart);
            IOUtils.readFully(in, bytes, 0, missing);
        }
        System.arraycopy(tail, footer - total + missing, bytes, missing, total - missing);
        CRC32 checksum = new CRC32();
        checksum.update(bytes);
        if ((int) checksum.getValue() != BytesUtils.getInt(tail, footer + 4)) {
            throw corrupt("index checksum mismatch");
        }
        int flags = BytesUtils.getInt(bytes, 0);
        ByteBuffer metadata = ByteBuffer.wrap(bytes);
        metadata.position(Integer.BYTES);
        lengths = readIndex(metadata);
        long[] spanLengths = readIndex(metadata);
        references = readIndex(metadata);
        firstSamples = readIndex(metadata);
        sampleCounts = readIndex(metadata);
        strides = (flags & AudioFormatWriter.HAS_STRIDE) != 0 ? readIndex(metadata) : sampleCounts;
        streamIndexes =
                (flags & AudioFormatWriter.HAS_STREAM_INDEX) != 0
                        ? readIndex(metadata)
                        : new long[spanLengths.length];
        // Each remaining flag adds one length-prefixed, skippable block in bit order.
        for (int bit = 2; bit < Integer.SIZE; bit++) {
            if ((flags & (1 << bit)) != 0) {
                int size = readLength(metadata);
                metadata.position(metadata.position() + size);
            }
        }
        if (metadata.hasRemaining()) {
            throw corrupt("unexpected trailing metadata");
        }
        offsets = new long[lengths.length];
        long payloadOffset = 0;
        for (int i = 0; i < lengths.length; i++) {
            if (lengths[i] <= 0 || lengths[i] > indexStart - payloadOffset) {
                throw corrupt("invalid payload length");
            }
            offsets[i] = payloadOffset;
            payloadOffset += lengths[i];
        }
        if (payloadOffset != indexStart) {
            throw corrupt("payload lengths do not cover the data region");
        }
        for (long[] index :
                new long[][] {references, firstSamples, sampleCounts, strides, streamIndexes}) {
            if (index.length != spanLengths.length) {
                throw corrupt("span indexes have different counts");
            }
        }
        spanEnds = new long[spanLengths.length];
        long rows = 0;
        for (int i = 0; i < spanLengths.length; i++) {
            long length = spanLengths[i];
            if (length <= 0 || rows > Integer.MAX_VALUE - length) {
                throw corrupt("invalid logical row count");
            }
            long reference = references[i];
            if (reference != AudioFormatWriter.NULL_REFERENCE
                    && reference != AudioFormatWriter.PLACEHOLDER_REFERENCE
                    && (reference < 0 || reference >= lengths.length)) {
                throw corrupt("invalid payload reference");
            }
            if (streamIndexes[i] < 0
                    || streamIndexes[i] > Integer.MAX_VALUE
                    || firstSamples[i] < 0
                    || sampleCounts[i] < 0
                    || strides[i] < 0) {
                throw corrupt("invalid audio span");
            }
            if (reference >= 0
                    && (sampleCounts[i] == 0
                            || strides[i] == 0
                            || firstSamples[i] > Long.MAX_VALUE - sampleCounts[i]
                            || length - 1
                                    > (Long.MAX_VALUE - firstSamples[i] - sampleCounts[i])
                                            / strides[i])) {
                throw corrupt("invalid decoded sample range");
            }
            rows += length;
            spanEnds[i] = rows;
        }
        rowCount = (int) rows;
        if (selection != null
                && !selection.isEmpty()
                && (selection.last() < 0 || selection.last() >= rowCount)) {
            throw corrupt("selection is outside the logical row range");
        }
        this.selection = selection == null ? null : selection.clone();
    }

    private static int readLength(ByteBuffer metadata) throws IOException {
        int size = VarLengthIntUtils.decodeInt(metadata);
        if (size > metadata.remaining()) {
            throw corrupt("invalid metadata block length");
        }
        return size;
    }

    private static long[] readIndex(ByteBuffer metadata) throws IOException {
        try {
            byte[] encoded = new byte[readLength(metadata)];
            metadata.get(encoded);
            return DeltaVarintCompressor.decompress(encoded);
        } catch (RuntimeException e) {
            throw new IOException("Corrupt audio file: invalid index encoding", e);
        }
    }

    public int rowCount() {
        return rowCount;
    }

    public int physicalAudioNumber() {
        return lengths.length;
    }

    public int spanNumber() {
        return spanEnds.length;
    }

    public @Nullable Iterator<Integer> selectionIterator() {
        return selection == null ? null : selection.iterator();
    }

    public boolean isNull(int row) {
        return references[span(row)] == AudioFormatWriter.NULL_REFERENCE;
    }

    public boolean isPlaceHolder(int row) {
        return references[span(row)] == AudioFormatWriter.PLACEHOLDER_REFERENCE;
    }

    public AudioFrameDescriptor frame(int row, String uri) {
        int span = span(row);
        long reference = references[span];
        if (reference < 0) {
            throw new IllegalStateException("Row does not reference an audio payload.");
        }
        int payload = (int) reference;
        long firstRow = span == 0 ? 0 : spanEnds[span - 1];
        return new AudioFrameDescriptor(
                uri,
                offsets[payload],
                lengths[payload],
                firstSamples[span] + (row - firstRow) * strides[span],
                sampleCounts[span],
                (int) streamIndexes[span]);
    }

    private int span(int row) {
        if (row < 0 || row >= rowCount) {
            throw new IndexOutOfBoundsException("Audio row outside the pack: " + row);
        }
        int span = Arrays.binarySearch(spanEnds, row + 1L);
        return span >= 0 ? span : -span - 1;
    }

    private static IOException corrupt(String message) {
        return new IOException("Corrupt audio file: " + message);
    }
}
