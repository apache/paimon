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

package org.apache.paimon.deletionvectors;

import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.options.MemorySize;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.apache.paimon.deletionvectors.BitmapDeletionVector.calculateChecksum;
import static org.apache.paimon.deletionvectors.ChainDeletionVectorsIndexFile.COMPRESSION_NONE;
import static org.apache.paimon.deletionvectors.ChainDeletionVectorsIndexFile.MAGIC_NUMBER;
import static org.apache.paimon.deletionvectors.ChainDeletionVectorsIndexFile.SERIALIZER_ID_ROARING_BITMAP_V1;
import static org.apache.paimon.deletionvectors.ChainDeletionVectorsIndexFile.TAIL_LENGTH;
import static org.apache.paimon.deletionvectors.ChainDeletionVectorsIndexFile.VERSION_ID_V1;
import static org.apache.paimon.utils.Preconditions.checkArgument;

/**
 * Reads footer metadata independently of payloads and coalesces selected payload ranges.
 *
 * <p>The directory follows {@link ChainDvFileKey} ordering: bucket ascending, then the bytes of
 * {@code SerializationUtils.serializeBinaryRow(sourcePartition)} in unsigned lexicographic order,
 * then fileName in UTF-16 order using {@link String#compareTo(String)}.
 */
public final class ChainDeletionVectorIndexFileReader {
    static final int MAX_COALESCED_READ_BYTES = 16 * 1024 * 1024;

    private final FileIO fileIO;
    private final Path path;
    private final long fileSize;

    public ChainDeletionVectorIndexFileReader(FileIO fileIO, Path path, long fileSize) {
        this.fileIO = fileIO;
        this.path = path;
        this.fileSize = fileSize;
    }

    /** Reads only the three-byte header, footer and fixed tail, never a DV payload. */
    public ChainDvFooter readFooter() throws IOException {
        if (fileSize < 3 + TAIL_LENGTH) {
            throw new IOException("Truncated chain DV index");
        }
        try (SeekableInputStream stream = fileIO.newInputStream(path)) {
            DataInputStream in = new DataInputStream(stream);
            byte version = in.readByte();
            byte serializer = in.readByte();
            byte compression = in.readByte();
            checkFormat(version, serializer, compression);
            stream.seek(fileSize - TAIL_LENGTH);
            long offset = in.readLong();
            int length = in.readInt();
            int checksum = in.readInt();
            if (in.readLong() != MAGIC_NUMBER) {
                throw new IOException("Invalid chain DV magic number");
            }
            ChainDeletionVectorsIndexFile.checkFooterSize(length);
            if (offset < 3
                    || offset > fileSize - TAIL_LENGTH
                    || length != fileSize - TAIL_LENGTH - offset) {
                throw new IOException("Invalid chain DV footer bounds");
            }
            byte[] bytes = new byte[length];
            stream.seek(offset);
            in.readFully(bytes);
            if (calculateChecksum(bytes) != checksum) {
                throw new IOException("Chain DV footer checksum mismatch");
            }
            try {
                ChainDvFooter footer =
                        ChainDvFooterCodec.decode(bytes, version, serializer, compression);
                long end = 3;
                ChainDvFileKey previous = null;
                for (ChainDvDirectoryEntry entry : footer.entries()) {
                    ChainDeletionVectorsIndexFile.checkEntrySize(entry.length());
                    if (entry.offset() < end
                            || entry.endOffset() < entry.offset()
                            || entry.endOffset() > offset
                            || (previous != null && previous.compareTo(entry.key()) >= 0)) {
                        throw new IOException("Invalid chain DV payload bounds or directory order");
                    }
                    end = entry.endOffset();
                    previous = entry.key();
                }
                return footer;
            } catch (IllegalArgumentException e) {
                throw new IOException("Invalid chain DV footer", e);
            }
        }
    }

    public Map<ChainDvFileKey, DeletionVector> readDeletionVectors(
            Collection<ChainDvFileKey> targetFiles, MemorySize rangeCoalesceGap)
            throws IOException {
        return readDeletionVectors(readFooter(), targetFiles, rangeCoalesceGap);
    }

    Map<ChainDvFileKey, DeletionVector> readDeletionVectors(
            ChainDvFooter footer,
            Collection<ChainDvFileKey> targetFiles,
            MemorySize rangeCoalesceGap)
            throws IOException {
        checkFormat(footer.version(), footer.serializerId(), footer.compressionId());
        checkArgument(rangeCoalesceGap.getBytes() >= 0, "Negative coalescing gap");
        Set<ChainDvFileKey> targets = new HashSet<>(targetFiles);
        List<ChainDvDirectoryEntry> selected = new ArrayList<>();
        for (ChainDvFileKey target : targets) {
            ChainDvDirectoryEntry entry = footer.entry(target).orElse(null);
            if (entry != null) {
                ChainDeletionVectorsIndexFile.checkEntrySize(entry.length());
                if (entry.offset() < 3
                        || entry.endOffset() <= entry.offset()
                        || entry.endOffset() > fileSize - TAIL_LENGTH) {
                    throw new IOException("Invalid chain DV entry bounds");
                }
                selected.add(entry);
            }
        }
        selected.sort(Comparator.comparingLong(ChainDvDirectoryEntry::offset));
        Map<ChainDvFileKey, DeletionVector> result = new LinkedHashMap<>();
        if (selected.isEmpty()) {
            return result;
        }
        try (SeekableInputStream stream = fileIO.newInputStream(path)) {
            int first = 0;
            while (first < selected.size()) {
                long start = selected.get(first).offset();
                long end = selected.get(first).endOffset();
                int limit = first + 1;
                while (limit < selected.size()) {
                    ChainDvDirectoryEntry next = selected.get(limit);
                    if (next.offset() - end > rangeCoalesceGap.getBytes()
                            || next.endOffset() - start > MAX_COALESCED_READ_BYTES) {
                        break;
                    }
                    end = next.endOffset();
                    limit++;
                }
                if (start < 3
                        || end > fileSize - TAIL_LENGTH
                        || end <= start
                        || end - start > ChainDeletionVectorsIndexFile.MAX_ALLOCATION_BYTES) {
                    throw new IOException("Invalid chain DV read range");
                }
                byte[] range = new byte[(int) (end - start)];
                stream.seek(start);
                new DataInputStream(stream).readFully(range);
                for (int i = first; i < limit; i++) {
                    ChainDvDirectoryEntry entry = selected.get(i);
                    DataInputStream record =
                            new DataInputStream(
                                    new ByteArrayInputStream(
                                            range,
                                            (int) (entry.offset() - start),
                                            (int) (entry.endOffset() - entry.offset())));
                    DeletionVector vector;
                    try {
                        vector = DeletionVector.read(record, (long) entry.length());
                    } catch (RuntimeException e) {
                        throw new IOException("Invalid chain DV payload", e);
                    }
                    if (!(vector instanceof BitmapDeletionVector)) {
                        throw new IOException("Unexpected chain DV bitmap type");
                    }
                    if (vector.getCardinality() != entry.cardinality()) {
                        throw new IOException("Chain DV cardinality mismatch");
                    }
                    result.put(entry.key(), vector);
                }
                first = limit;
            }
        }
        return result;
    }

    public Map<ChainDvFileKey, DeletionVector> readAllDeletionVectors() throws IOException {
        ChainDvFooter footer = readFooter();
        return readDeletionVectors(
                footer,
                footer.entries().stream()
                        .map(ChainDvDirectoryEntry::key)
                        .collect(Collectors.toList()),
                MemorySize.ofBytes(0));
    }

    private static void checkFormat(byte version, byte serializer, byte compression)
            throws IOException {
        if (version != VERSION_ID_V1
                || serializer != SERIALIZER_ID_ROARING_BITMAP_V1
                || compression != COMPRESSION_NONE) {
            throw new IOException("Unsupported chain DV version, serializer or compression");
        }
    }
}
