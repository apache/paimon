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
import org.apache.paimon.fs.PositionOutputStream;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.index.IndexPathFactory;

import java.io.DataOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

import static org.apache.paimon.deletionvectors.BitmapDeletionVector.calculateChecksum;
import static org.apache.paimon.deletionvectors.ChainDeletionVectorsIndexFile.CHAIN_DELETION_VECTORS_INDEX;
import static org.apache.paimon.deletionvectors.ChainDeletionVectorsIndexFile.COMPRESSION_NONE;
import static org.apache.paimon.deletionvectors.ChainDeletionVectorsIndexFile.MAGIC_NUMBER;
import static org.apache.paimon.deletionvectors.ChainDeletionVectorsIndexFile.SERIALIZER_ID_ROARING_BITMAP_V1;
import static org.apache.paimon.deletionvectors.ChainDeletionVectorsIndexFile.VERSION_ID_V1;
import static org.apache.paimon.utils.Preconditions.checkArgument;

/** Writes one self-describing chain DV index with a fixed-size tail. */
final class ChainDeletionVectorIndexFileWriter {
    private final FileIO fileIO;
    private final IndexPathFactory pathFactory;

    ChainDeletionVectorIndexFileWriter(FileIO fileIO, IndexPathFactory pathFactory) {
        this.fileIO = fileIO;
        this.pathFactory = pathFactory;
    }

    IndexFileMeta write(
            Map<ChainDvFileKey, DeletionVector> input,
            Set<ChainDvFileKey> fullyDeletedFiles,
            ChainDvDependencyFingerprint fingerprint)
            throws IOException {
        checkArgument(
                input.keySet().containsAll(fullyDeletedFiles),
                "Fully-deleted files must have DV payloads");
        Path path = pathFactory.newPath();
        List<ChainDvDirectoryEntry> entries = new ArrayList<>();
        long fileSize;
        PositionOutputStream output = fileIO.newOutputStream(path, false);
        try (PositionOutputStream stream = output) {
            DataOutputStream out = new DataOutputStream(stream);
            out.writeByte(VERSION_ID_V1);
            out.writeByte(SERIALIZER_ID_ROARING_BITMAP_V1);
            out.writeByte(COMPRESSION_NONE);
            for (Map.Entry<ChainDvFileKey, DeletionVector> item : new TreeMap<>(input).entrySet()) {
                checkArgument(
                        item.getValue() instanceof BitmapDeletionVector,
                        "Unsupported chain DV serializer");
                long offset = stream.getPos();
                int length = item.getValue().serializeTo(out);
                ChainDeletionVectorsIndexFile.checkEntrySize(length);
                entries.add(
                        new ChainDvDirectoryEntry(
                                item.getKey(),
                                offset,
                                length,
                                item.getValue().getCardinality(),
                                fullyDeletedFiles.contains(item.getKey())));
            }
            long footerOffset = stream.getPos();
            byte[] footer =
                    ChainDvFooterCodec.encode(
                            new ChainDvFooter(
                                    VERSION_ID_V1,
                                    SERIALIZER_ID_ROARING_BITMAP_V1,
                                    COMPRESSION_NONE,
                                    entries,
                                    fingerprint));
            out.write(footer);
            out.writeLong(footerOffset);
            out.writeInt(footer.length);
            out.writeInt(calculateChecksum(footer));
            out.writeLong(MAGIC_NUMBER);
            fileSize = stream.getPos();
        } catch (IOException | RuntimeException e) {
            fileIO.deleteQuietly(path);
            throw e;
        }
        return new IndexFileMeta(
                CHAIN_DELETION_VECTORS_INDEX,
                path.getName(),
                fileSize,
                entries.size(),
                null,
                pathFactory.isExternalPath() ? path.toString() : null,
                null);
    }
}
