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
import org.apache.paimon.data.Blob;
import org.apache.paimon.data.BlobDescriptor;
import org.apache.paimon.data.BlobFetchMetricReporter;
import org.apache.paimon.data.BlobPlaceholder;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.format.FileAwareFormatWriter;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.PositionOutputStream;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.DeltaVarintCompressor;
import org.apache.paimon.utils.LongArrayList;
import org.apache.paimon.utils.VarLengthIntUtils;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import java.util.zip.CRC32;

import static org.apache.paimon.utils.Preconditions.checkArgument;
import static org.apache.paimon.utils.StreamUtils.intToLittleEndian;

/** Packs encoded audio once per source range and indexes regularly spaced decoded sample ranges. */
public class AudioFormatWriter implements FileAwareFormatWriter {

    public static final byte VERSION = 1;
    public static final int MAGIC_NUMBER = 0x4F494455; // "UDIO" in little endian
    public static final long NULL_REFERENCE = -1L;
    public static final long PLACEHOLDER_REFERENCE = -2L;
    public static final int FILE_FOOTER_LENGTH = Integer.BYTES * 3 + Byte.BYTES;
    static final int HAS_STRIDE = 1;
    static final int HAS_STREAM_INDEX = 2;
    public static final int MAX_INDEX_BYTES = 64 * 1024 * 1024;

    // Reserve the flags, seven array lengths, the open span and one more row (including
    // a new payload). A later span can enable either optional array for the whole file.
    private static final int INDEX_RESERVE = Integer.BYTES + 7 * 5 + (6 + 7) * 10;

    private final PositionOutputStream out;
    private final RawAudioPayloadWriter payloadWriter;
    private final LongArrayList physicalAudioLengths = new LongArrayList(16);
    private final LongArrayList spanLengths = new LongArrayList(16);
    private final LongArrayList spanReferences = new LongArrayList(16);
    private final LongArrayList spanStreamIndexes = new LongArrayList(16);
    private final LongArrayList spanFirstSamples = new LongArrayList(16);
    private final LongArrayList spanSampleCounts = new LongArrayList(16);
    private final Map<BlobDescriptor, Integer> physicalAudios = new HashMap<>();
    private final LongArrayList spanStrides = new LongArrayList(16);
    private long indexBytes;
    private int flags;
    private long currentStride;
    private long currentSpanLength;
    private long currentReference;
    private int currentStreamIndex;
    private long currentFirstSample;
    private long currentLastSample;
    private long currentSampleCount;
    private long rowCount;
    private boolean closed;

    public AudioFormatWriter(
            PositionOutputStream out,
            RowType type,
            boolean writeNullOnMissingFile,
            boolean writeNullOnFetchFailure,
            BlobFetchMetricReporter reporter,
            int copyBufferSize) {
        checkArgument(type.getFieldCount() == 1, "AudioFormatWriter only supports one field.");
        this.out = out;
        this.payloadWriter =
                new RawAudioPayloadWriter(
                        out,
                        type.getFieldNames().get(0),
                        writeNullOnMissingFile,
                        writeNullOnFetchFailure,
                        reporter,
                        copyBufferSize);
    }

    @Override
    public void setFile(Path file) {
        payloadWriter.setFile(file);
    }

    @Override
    public boolean deleteFileUponAbort() {
        return true;
    }

    @Override
    public void addElement(InternalRow element) throws IOException {
        checkArgument(element.getFieldCount() == 1, "AudioFormatWriter only supports one field.");
        checkArgument(rowCount < Integer.MAX_VALUE, "Audio pack has too many logical rows.");
        if (element.isNullAt(0)) {
            append(NULL_REFERENCE, 0, 0, 0);
            return;
        }
        Blob blob = element.getBlob(0);
        if (blob == BlobPlaceholder.INSTANCE) {
            append(PLACEHOLDER_REFERENCE, 0, 0, 0);
            return;
        }
        AudioFrameDescriptor frame = AudioFrameDescriptor.fromBlob(blob);
        checkArgument(
                frame != null,
                "Audio fields require an exact BlobRef containing an AudioFrameDescriptor.");
        BlobDescriptor payload = frame.payloadDescriptor();
        Integer ordinal = physicalAudios.get(payload);
        if (ordinal == null) {
            long length = payloadWriter.write(element);
            if (length == BlobFormatWriter.NULL_LENGTH) {
                append(NULL_REFERENCE, 0, 0, 0);
                return;
            }
            ordinal = physicalAudioLengths.size();
            addIndex(physicalAudioLengths, length);
            physicalAudios.put(payload, ordinal);
        }
        append(ordinal, frame.streamIndex(), frame.startSample(), frame.sampleCount());
    }

    private void append(long reference, int streamIndex, long startSample, long sampleCount) {
        rowCount++;
        long stride = startSample - currentLastSample;
        if (currentSpanLength > 0
                && currentReference == reference
                && (reference < 0
                        || (currentStreamIndex == streamIndex
                                && currentSampleCount == sampleCount
                                && stride > 0
                                && (currentSpanLength == 1 || stride == currentStride)))) {
            currentStride = stride;
            currentSpanLength++;
            currentLastSample = startSample;
            return;
        }
        flushSpan();
        currentReference = reference;
        currentStreamIndex = streamIndex;
        currentFirstSample = startSample;
        currentLastSample = startSample;
        currentSampleCount = sampleCount;
        currentStride = sampleCount;
        currentSpanLength = 1;
    }

    private void flushSpan() {
        if (currentSpanLength == 0) {
            return;
        }
        addIndex(spanLengths, currentSpanLength);
        addIndex(spanReferences, currentReference);
        addIndex(spanStreamIndexes, currentStreamIndex);
        addIndex(spanFirstSamples, currentFirstSample);
        addIndex(spanSampleCounts, currentSampleCount);
        addIndex(spanStrides, currentStride);
        if (currentStride != currentSampleCount) {
            flags |= HAS_STRIDE;
        }
        if (currentStreamIndex != 0) {
            flags |= HAS_STREAM_INDEX;
        }
        currentSpanLength = 0;
    }

    private void addIndex(LongArrayList values, long value) {
        long delta = values.size() == 0 ? value : value - values.get(values.size() - 1);
        // Match DeltaVarintCompressor without encoding or rescanning previous spans.
        long zigzag = (delta << 1) ^ (delta >> 63);
        indexBytes += Math.max(1, (Long.SIZE - Long.numberOfLeadingZeros(zigzag) + 6) / 7);
        values.add(value);
    }

    @Override
    public boolean reachTargetSize(boolean suggestedCheck, long targetSize) throws IOException {
        return rowCount >= Integer.MAX_VALUE
                || reachesIndexLimit(MAX_INDEX_BYTES)
                || out.getPos() >= targetSize;
    }

    boolean reachesIndexLimit(int limit) {
        return indexBytes + INDEX_RESERVE >= limit;
    }

    private static void writeIndex(ByteArrayOutputStream metadata, LongArrayList values)
            throws IOException {
        byte[] encoded = DeltaVarintCompressor.compressLongArrayList(values);
        VarLengthIntUtils.encodeInt(metadata, encoded.length);
        if (encoded.length > MAX_INDEX_BYTES - metadata.size()) {
            throw new IOException("Audio pack indexes exceed 64 MiB.");
        }
        metadata.write(encoded);
    }

    @Override
    public void close() throws IOException {
        if (closed) {
            return;
        }
        try {
            flushSpan();
            payloadWriter.close();
            ByteArrayOutputStream metadata = new ByteArrayOutputStream();
            metadata.write(intToLittleEndian(flags));
            writeIndex(metadata, physicalAudioLengths);
            writeIndex(metadata, spanLengths);
            writeIndex(metadata, spanReferences);
            writeIndex(metadata, spanFirstSamples);
            writeIndex(metadata, spanSampleCounts);
            if ((flags & HAS_STRIDE) != 0) {
                writeIndex(metadata, spanStrides);
            }
            if ((flags & HAS_STREAM_INDEX) != 0) {
                writeIndex(metadata, spanStreamIndexes);
            }
            byte[] bytes = metadata.toByteArray();
            CRC32 checksum = new CRC32();
            checksum.update(bytes);
            out.write(bytes);
            out.write(intToLittleEndian(bytes.length));
            out.write(intToLittleEndian((int) checksum.getValue()));
            out.write(intToLittleEndian(MAGIC_NUMBER));
            out.write(VERSION);
        } finally {
            closed = true;
        }
    }

    private static class RawAudioPayloadWriter extends AbstractBlobElementWriter {
        private RawAudioPayloadWriter(
                PositionOutputStream out,
                String fieldName,
                boolean writeNullOnMissingFile,
                boolean writeNullOnFetchFailure,
                BlobFetchMetricReporter reporter,
                int copyBufferSize) {
            super(
                    out,
                    fieldName,
                    null,
                    writeNullOnMissingFile,
                    writeNullOnFetchFailure,
                    reporter,
                    copyBufferSize);
        }

        @Override
        public long write(InternalRow row) throws IOException {
            BlobFetchResult fetchResult = getBlob(() -> row.getBlob(0));
            if (fetchResult.fetchFailure()) {
                return BlobFormatWriter.NULL_LENGTH;
            }
            BlobCopySource source = prepareBlobSource(fetchResult.blob());
            if (source == null) {
                return BlobFormatWriter.NULL_LENGTH;
            }
            BlobDescriptor written = writeBlobData(source);
            checkArgument(written.length() > 0, "Encoded audio payload must not be empty.");
            recordSuccess(written.length());
            return written.length();
        }
    }
}
