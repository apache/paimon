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

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.Arrays;
import java.util.Iterator;
import java.util.zip.CRC32;

/** Validated payload and sample-run indexes of an audio pack. */
public class AudioFileMeta {
    private final long[] lengths;
    private final long[] offsets;
    private final long[] runEnds;
    private final long[] references;
    private final long[] streamIndexes;
    private final long[] firstSamples;
    private final long[] sampleCounts;
    private final int rowCount;
    private final @Nullable RoaringBitmap32 selection;

    public AudioFileMeta(SeekableInputStream in, long fileSize, @Nullable RoaringBitmap32 selection)
            throws IOException {
        if (fileSize < AudioFormatWriter.FILE_FOOTER_LENGTH) {
            throw corrupt("file is smaller than its footer");
        }
        long footerStart = fileSize - AudioFormatWriter.FILE_FOOTER_LENGTH;
        byte[] footer = new byte[AudioFormatWriter.FILE_FOOTER_LENGTH];
        in.seek(footerStart);
        IOUtils.readFully(in, footer);
        if (BytesUtils.getInt(footer, 28) != AudioFormatWriter.MAGIC_NUMBER) {
            throw corrupt("invalid footer magic");
        }
        if (footer[32] != AudioFormatWriter.VERSION) {
            throw corrupt("unsupported version " + footer[32]);
        }
        int[] sizes = new int[6];
        long total = 0;
        for (int i = 0; i < sizes.length; i++) {
            sizes[i] = BytesUtils.getInt(footer, i * Integer.BYTES);
            if (sizes[i] < 0) {
                throw corrupt("negative index length");
            }
            total += sizes[i];
        }
        if (total > footerStart || total > AudioFormatWriter.MAX_INDEX_BYTES) {
            throw corrupt("index lengths exceed the file or metadata limit");
        }
        long indexStart = footerStart - total;
        in.seek(indexStart);
        byte[][] raw = new byte[6][];
        CRC32 checksum = new CRC32();
        for (int i = 0; i < raw.length; i++) {
            raw[i] = new byte[sizes[i]];
            IOUtils.readFully(in, raw[i]);
            checksum.update(raw[i]);
        }
        checksum.update(footer, 0, 24);
        if (checksum.getValue() != (BytesUtils.getInt(footer, 24) & 0xffffffffL)) {
            throw corrupt("index checksum mismatch");
        }
        long[][] indexes = new long[6][];
        try {
            for (int i = 0; i < indexes.length; i++) {
                indexes[i] = DeltaVarintCompressor.decompress(raw[i], true);
            }
        } catch (RuntimeException e) {
            throw new IOException("Corrupt audio file: invalid index encoding", e);
        }
        lengths = indexes[0];
        long[] runLengths = indexes[1];
        references = indexes[2];
        streamIndexes = indexes[3];
        firstSamples = indexes[4];
        sampleCounts = indexes[5];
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
        for (int i = 2; i < indexes.length; i++) {
            if (indexes[i].length != runLengths.length) {
                throw corrupt("run indexes have different counts");
            }
        }
        runEnds = new long[runLengths.length];
        long rows = 0;
        for (int i = 0; i < runLengths.length; i++) {
            long length = runLengths[i];
            if (length <= 0 || rows > Integer.MAX_VALUE - length) {
                throw corrupt("invalid logical row count");
            }
            long reference = references[i];
            if (reference != AudioFormatWriter.NULL_REFERENCE
                    && reference != AudioFormatWriter.PLACEHOLDER_REFERENCE
                    && (reference < 0 || reference >= lengths.length)) {
                throw corrupt("invalid payload reference");
            }
            if (reference >= 0
                    && (streamIndexes[i] < 0
                            || streamIndexes[i] > Integer.MAX_VALUE
                            || firstSamples[i] < 0
                            || sampleCounts[i] <= 0
                            || length > (Long.MAX_VALUE - firstSamples[i]) / sampleCounts[i])) {
                throw corrupt("invalid decoded sample range");
            }
            rows += length;
            runEnds[i] = rows;
        }
        rowCount = (int) rows;
        if (selection != null
                && !selection.isEmpty()
                && (selection.last() < 0 || selection.last() >= rowCount)) {
            throw corrupt("selection is outside the logical row range");
        }
        this.selection = selection == null ? null : selection.clone();
    }

    public int rowCount() {
        return rowCount;
    }

    public int physicalAudioNumber() {
        return lengths.length;
    }

    public int runNumber() {
        return runEnds.length;
    }

    public @Nullable Iterator<Integer> selectionIterator() {
        return selection == null ? null : selection.iterator();
    }

    public boolean isNull(int row) {
        return references[run(row)] == AudioFormatWriter.NULL_REFERENCE;
    }

    public boolean isPlaceHolder(int row) {
        return references[run(row)] == AudioFormatWriter.PLACEHOLDER_REFERENCE;
    }

    public AudioFrameDescriptor frame(int row, String uri) {
        int run = run(row);
        long reference = references[run];
        if (reference < 0) {
            throw new IllegalStateException("Row does not reference an audio payload.");
        }
        int payload = (int) reference;
        long firstRow = run == 0 ? 0 : runEnds[run - 1];
        return new AudioFrameDescriptor(
                uri,
                offsets[payload],
                lengths[payload],
                firstSamples[run] + (row - firstRow) * sampleCounts[run],
                sampleCounts[run],
                (int) streamIndexes[run]);
    }

    private int run(int row) {
        if (row < 0 || row >= rowCount) {
            throw new IndexOutOfBoundsException("Audio row outside the pack: " + row);
        }
        int run = Arrays.binarySearch(runEnds, row + 1L);
        return run >= 0 ? run : -run - 1;
    }

    private static IOException corrupt(String message) {
        return new IOException("Corrupt audio file: " + message);
    }
}
