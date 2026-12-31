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
import org.apache.paimon.index.IndexFile;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.index.IndexPathFactory;
import org.apache.paimon.options.MemorySize;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Collection;
import java.util.Collections;
import java.util.Map;
import java.util.Set;

import static org.apache.paimon.utils.Preconditions.checkArgument;

/**
 * A self-contained deletion vector index for one logical primary-key chain partition. Unlike
 * ordinary per-bucket deletion vectors, a single index can mask rows from multiple source
 * partitions and buckets. Only the file pointer is stored in {@link IndexFileMeta}.
 *
 * <p>The file contains a three-byte header (version, serializer, compression), native bitmap
 * records, a footer (partition dictionary, sorted directory and dependency fingerprint), and a
 * fixed tail (footer offset, length, CRC32 and magic). All framing integers are big-endian.
 */
public class ChainDeletionVectorsIndexFile extends IndexFile {
    public static final String CHAIN_DELETION_VECTORS_INDEX = "CHAIN_DELETION_VECTORS";
    public static final byte VERSION_ID_V1 = 1;
    public static final byte SERIALIZER_ID_ROARING_BITMAP_V1 = 1;
    public static final byte COMPRESSION_NONE = 0;
    public static final long MAGIC_NUMBER = 0x4348445649445831L;
    public static final int TAIL_LENGTH = 24;
    static final int MAX_ALLOCATION_BYTES = 64 * 1024 * 1024;

    static void checkFooterSize(int length) throws IOException {
        if (length < 0 || length > MAX_ALLOCATION_BYTES) {
            throw new IOException("Invalid chain DV footer bounds");
        }
    }

    static void checkEntrySize(int length) throws IOException {
        // Each payload is framed by a four-byte length and checksum.
        if (length < BitmapDeletionVector.MAGIC_NUMBER_SIZE_BYTES
                || length > MAX_ALLOCATION_BYTES - 8) {
            throw new IOException("Invalid chain DV entry bounds");
        }
    }

    public ChainDeletionVectorsIndexFile(FileIO fileIO, IndexPathFactory pathFactory) {
        super(fileIO, pathFactory);
    }

    public IndexFileMeta write(
            Map<ChainDvFileKey, DeletionVector> vectors,
            Set<ChainDvFileKey> fullyDeletedFiles,
            ChainDvDependencyFingerprint fingerprint) {
        try {
            return new ChainDeletionVectorIndexFileWriter(fileIO, pathFactory)
                    .write(vectors, fullyDeletedFiles, fingerprint);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to write chain deletion vectors", e);
        }
    }

    public IndexFileMeta write(
            Map<ChainDvFileKey, DeletionVector> vectors, ChainDvDependencyFingerprint fingerprint) {
        return write(vectors, Collections.emptySet(), fingerprint);
    }

    public ChainDeletionVectorIndexFileReader createReader(IndexFileMeta meta) {
        checkArgument(
                CHAIN_DELETION_VECTORS_INDEX.equals(meta.indexType()), "Not a chain DV index");
        return new ChainDeletionVectorIndexFileReader(fileIO, path(meta), meta.fileSize());
    }

    /** Reads the directory and dependencies without loading any bitmaps. */
    public ChainDvFooter readFooter(IndexFileMeta meta) {
        try {
            return createReader(meta).readFooter();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    public Map<ChainDvFileKey, DeletionVector> readAllDeletionVectors(IndexFileMeta meta) {
        try {
            return createReader(meta).readAllDeletionVectors();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    public Map<ChainDvFileKey, DeletionVector> readDeletionVectors(
            IndexFileMeta meta, Collection<ChainDvFileKey> targets, MemorySize gap) {
        try {
            return createReader(meta).readDeletionVectors(targets, gap);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
