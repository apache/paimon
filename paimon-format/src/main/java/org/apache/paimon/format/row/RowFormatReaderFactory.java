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

package org.apache.paimon.format.row;

import org.apache.paimon.data.InternalRow;
import org.apache.paimon.format.FormatReaderFactory;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.fs.cache.CachingSeekableInputStream;
import org.apache.paimon.io.cache.FileReadCache;
import org.apache.paimon.reader.FileRecordReader;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.IOUtils;
import org.apache.paimon.utils.NestedProjectedRow;

import java.io.IOException;

/** Factory for creating {@link RowFormatReader}. */
public class RowFormatReaderFactory implements FormatReaderFactory {

    private static final int TAIL_PREFETCH_SIZE = 64 * 1024;

    private final RowType rowType;
    private final RowType projectedRowType;

    public RowFormatReaderFactory(RowType rowType, RowType projectedRowType) {
        this.rowType = rowType;
        this.projectedRowType = projectedRowType;
    }

    @Override
    public FileRecordReader<InternalRow> createReader(Context context) throws IOException {
        FileIO fileIO = context.fileIO();
        Path path = context.filePath();
        long fileSize = context.fileSize();

        SeekableInputStream in = fileIO.newInputStream(path);

        // Ownership of the stream passes to RowFormatReader only on the last line. Everything
        // before it parses lengths and offsets taken from the file itself, so a truncated or
        // corrupt file can throw anywhere in between and would otherwise leak the stream.
        try {
            FileReadCache cache = context.metadataCache();
            Metadata metadata =
                    cache == null
                            ? readMetadata(in, path, fileSize)
                            : cache.getOrLoad(
                                    new FileReadCache.Key<>(path, fileSize, Metadata.class),
                                    () -> readMetadata(in, path, fileSize),
                                    Metadata::retainedSizeInBytes);
            if (cache != null) {
                CachingSeekableInputStream.ensureFileAvailable(in);
            }
            return new RowFormatReader(
                    in,
                    path,
                    metadata.footer,
                    metadata.blockIndex,
                    rowType,
                    // Each reader needs its own wrapper: it is mutated in place per row,
                    // so sharing one instance across readers corrupts interleaved reads.
                    NestedProjectedRow.create(rowType, projectedRowType),
                    context.selection());
        } catch (Throwable t) {
            IOUtils.closeQuietly(in);
            throw t;
        }
    }

    private static Metadata readMetadata(SeekableInputStream in, Path path, long fileSize)
            throws IOException {
        if (fileSize < RowFileFooter.FOOTER_SIZE) {
            throw new IOException(
                    String.format(
                            "Row file %s holds %d bytes, too few for a %d-byte footer.",
                            path, fileSize, RowFileFooter.FOOTER_SIZE));
        }

        int tailSize = (int) Math.min(TAIL_PREFETCH_SIZE, fileSize);
        long tailOffset = fileSize - tailSize;
        in.seek(tailOffset);
        byte[] tailBuf = new byte[tailSize];
        IOUtils.readFully(in, tailBuf);

        RowFileFooter footer =
                RowFileFooter.readFrom(tailBuf, tailSize - RowFileFooter.FOOTER_SIZE);
        footer.validate(fileSize);

        RowBlockIndex blockIndex;
        if (footer.indexOffset >= tailOffset) {
            int indexOffsetInBuf = (int) (footer.indexOffset - tailOffset);
            byte[] indexData = new byte[footer.indexLength];
            System.arraycopy(tailBuf, indexOffsetInBuf, indexData, 0, footer.indexLength);
            blockIndex = RowBlockIndex.readFrom(indexData);
        } else {
            blockIndex = RowBlockIndex.readFrom(in, footer.indexOffset, footer.indexLength);
        }
        blockIndex.validate(footer);
        return new Metadata(footer, blockIndex);
    }

    private static final class Metadata {
        private final RowFileFooter footer;
        private final RowBlockIndex blockIndex;

        private Metadata(RowFileFooter footer, RowBlockIndex blockIndex) {
            this.footer = footer;
            this.blockIndex = blockIndex;
        }

        private long retainedSizeInBytes() {
            // Offsets, compressed and uncompressed sizes and first row positions.
            return 160L + 4L * Long.BYTES * blockIndex.blockCount();
        }
    }
}
