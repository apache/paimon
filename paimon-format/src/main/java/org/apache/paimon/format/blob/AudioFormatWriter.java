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
import org.apache.paimon.data.BlobRef;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.format.FileAwareFormatWriter;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.PositionOutputStream;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.DeltaVarintCompressor;
import org.apache.paimon.utils.LongArrayList;
import org.apache.paimon.utils.UriReader;

import java.io.IOException;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.Map;
import java.util.zip.CRC32;

import static org.apache.paimon.utils.Preconditions.checkArgument;
import static org.apache.paimon.utils.StreamUtils.intToLittleEndian;

/** Packs encoded audio once per source range and indexes contiguous decoded sample ranges. */
public class AudioFormatWriter implements FileAwareFormatWriter {

    public static final byte VERSION = 1;
    public static final int MAGIC_NUMBER = 0x4F494455; // "UDIO" in little endian
    public static final long NULL_REFERENCE = -1L;
    public static final long PLACEHOLDER_REFERENCE = -2L;
    public static final int FILE_FOOTER_LENGTH = Integer.BYTES * 8 + Byte.BYTES;
    public static final int MAX_INDEX_BYTES = 64 * 1024 * 1024;

    private final PositionOutputStream out;
    private final RawAudioPayloadWriter payloadWriter;
    private final LongArrayList physicalAudioLengths = new LongArrayList(16);
    private final LongArrayList runLengths = new LongArrayList(16);
    private final LongArrayList runReferences = new LongArrayList(16);
    private final LongArrayList runStreamIndexes = new LongArrayList(16);
    private final LongArrayList runFirstSamples = new LongArrayList(16);
    private final LongArrayList runSampleCounts = new LongArrayList(16);
    private final Map<Object, Map<BlobDescriptor, Integer>> physicalAudios =
            new IdentityHashMap<>();

    private long currentRunLength;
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
        UriReader reader = ((BlobRef) blob).uriReader();
        Object source =
                reader.getClass() == UriReader.FileUriReader.class
                        ? ((UriReader.FileUriReader) reader).fileIO()
                        : reader;
        Map<BlobDescriptor, Integer> sources =
                physicalAudios.computeIfAbsent(source, ignored -> new HashMap<>());
        BlobDescriptor payload = frame.payloadDescriptor();
        Integer ordinal = sources.get(payload);
        if (ordinal == null) {
            long length = payloadWriter.write(element);
            if (length == BlobFormatWriter.NULL_LENGTH) {
                append(NULL_REFERENCE, 0, 0, 0);
                return;
            }
            ordinal = physicalAudioLengths.size();
            physicalAudioLengths.add(length);
            sources.put(payload, ordinal);
        }
        append(ordinal, frame.streamIndex(), frame.startSample(), frame.sampleCount());
    }

    private void append(long reference, int streamIndex, long startSample, long sampleCount) {
        rowCount++;
        if (currentRunLength > 0
                && currentReference == reference
                && (reference < 0
                        || (currentStreamIndex == streamIndex
                                && currentSampleCount == sampleCount
                                && startSample == currentLastSample + sampleCount))) {
            currentRunLength++;
            currentLastSample = startSample;
            return;
        }
        flushRun();
        currentReference = reference;
        currentStreamIndex = streamIndex;
        currentFirstSample = startSample;
        currentLastSample = startSample;
        currentSampleCount = sampleCount;
        currentRunLength = 1;
    }

    private void flushRun() {
        if (currentRunLength == 0) {
            return;
        }
        runLengths.add(currentRunLength);
        runReferences.add(currentReference);
        runStreamIndexes.add(currentStreamIndex);
        runFirstSamples.add(currentFirstSample);
        runSampleCounts.add(currentSampleCount);
        currentRunLength = 0;
    }

    @Override
    public boolean reachTargetSize(boolean suggestedCheck, long targetSize) throws IOException {
        return out.getPos() >= targetSize;
    }

    @Override
    public void close() throws IOException {
        if (closed) {
            return;
        }
        try {
            flushRun();
            payloadWriter.close();
            byte[][] indexes = {
                DeltaVarintCompressor.compressLongArrayList(physicalAudioLengths),
                DeltaVarintCompressor.compressLongArrayList(runLengths),
                DeltaVarintCompressor.compressLongArrayList(runReferences),
                DeltaVarintCompressor.compressLongArrayList(runStreamIndexes),
                DeltaVarintCompressor.compressLongArrayList(runFirstSamples),
                DeltaVarintCompressor.compressLongArrayList(runSampleCounts)
            };
            long indexBytes = 0;
            for (byte[] index : indexes) {
                indexBytes += index.length;
            }
            if (indexBytes > MAX_INDEX_BYTES) {
                throw new IOException("Audio pack indexes exceed 64 MiB.");
            }
            CRC32 checksum = new CRC32();
            for (byte[] index : indexes) {
                out.write(index);
                checksum.update(index);
            }
            for (byte[] index : indexes) {
                byte[] length = intToLittleEndian(index.length);
                out.write(length);
                checksum.update(length);
            }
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
