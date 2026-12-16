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

package org.apache.paimon.globalindex.rtree;

import org.apache.paimon.fs.PositionOutputStream;
import org.apache.paimon.geo.BoundingBox;
import org.apache.paimon.globalindex.GlobalIndexSingleColumnWriter;
import org.apache.paimon.globalindex.ResultEntry;
import org.apache.paimon.globalindex.io.GlobalIndexFileWriter;
import org.apache.paimon.globalindex.rtree.RTreeIndexFile.Entry;
import org.apache.paimon.utils.RoaringNavigableMap64;

import javax.annotation.Nullable;

import java.io.Closeable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.zip.CRC32;

import static org.apache.paimon.utils.Preconditions.checkArgument;
import static org.apache.paimon.utils.Preconditions.checkState;

/**
 * Writes one packed R-tree index file. For example, eight non-empty geometries and one NULL with
 * two entries per page produce this layout (P0 through P6 are physical page IDs).
 *
 * <pre>
 * Physical blocks and when they are read (EOF at the top)
 *
 *    EOF +--------------------------+
 *        | Footer (104 bytes)       |----> Checked on file open
 *        +--------------------------+
 *        | Non-NULL row-ID bitmap   |----> IS NOT NULL lookup
 *        +--------------------------+
 *        | NULL row-ID bitmap       |----> IS NULL lookup
 *        +--------------------------+
 *        | P6      Root page        |----> Spatial lookup starts here
 *        +--------------------------+----+
 *        | P5, P4  Branch pages     |    +--> Follow intersecting child boxes
 *        +--------------------------+    |
 *        | P3..P0  Leaf pages       |    |
 * Byte 0 +--------------------------+----+
 * </pre>
 *
 * <pre>
 * File order, from byte 0 to EOF
 *
 * [P0][P1][P2][P3][P4][P5][P6] [NULL row IDs][non-NULL row IDs] [footer]
 *  |------ tree pages -------| |------ Roaring bitmaps -------| 104 bytes
 *
 * Page     [entry count | level | (bbox, ID) slots | zero padding | CRC32]
 * Bitmap   [portable Roaring64 | CRC32]  (an empty bitmap takes zero bytes)
 * Footer   [magic | version | page capacity | counts | row-ID bounds | file bbox |
 *           NULL bitmap length | non-NULL bitmap length | CRC32]
 *
 * Tree followed by a spatial lookup
 *
 *                        P6 (root)
 *                       /         \
 *                 P4 (branch)   P5 (branch)      entry = (child bbox, child page ID)
 *                  /     \       /     \
 *                P0      P1    P2      P3        entry = (geometry bbox, relative row ID)
 * </pre>
 *
 * <p><b>Write.</b> The caller supplies envelopes in Hilbert order. The writer appends each full
 * leaf page and keeps its bounding box and page ID in memory. {@link #finish()} writes the final
 * leaf page, if any, and packs the leaf summaries into P4 and P5. Their summaries form P6, the
 * root. The writer then appends the row-ID bitmaps and the footer. A NULL geometry contributes only
 * to the NULL bitmap, and an empty geometry contributes only to the non-NULL bitmap.
 *
 * <p><b>Read.</b> The manifest holds a copy of the footer so the reader can prune files by bounding
 * box. On opening a file it checks the footer at EOF. The last page of a non-empty tree is its
 * root. A query intersecting only P4's branch descends from P6 to P4, then tests the child boxes
 * there before reading P0 or P1. Each page starts at {@code pageId * (12 + 40 * pageCapacity)}. For
 * a null predicate the footer's bitmap lengths let the reader go straight to the requested bitmap.
 */
public final class RTreeIndexWriter implements GlobalIndexSingleColumnWriter, Closeable {

    private final String filePath;
    private final PositionOutputStream out;
    private final int pageSize;
    private final List<Entry> leafEntries = new ArrayList<>();
    private final List<Entry> leafPages = new ArrayList<>();
    private final RoaringNavigableMap64 nulls = new RoaringNavigableMap64();
    private final RoaringNavigableMap64 nonNulls = new RoaringNavigableMap64();

    private long items;
    private long rowCount;
    private long nextPageId;
    private long firstRow = Long.MAX_VALUE;
    private long lastRow = -1;
    private BoundingBox bounds = BoundingBox.empty();
    private boolean closed;

    RTreeIndexWriter(GlobalIndexFileWriter indexFileWriter, int pageSize) throws IOException {
        this.filePath = indexFileWriter.newFilePath(RTreeGlobalIndexerFactory.IDENTIFIER);
        this.out = indexFileWriter.newOutputStream(filePath);
        this.pageSize = pageSize;
    }

    @Override
    public void write(@Nullable Object key, long relativeRowId) {
        checkState(!closed, "R-tree writer is already finished or closed.");
        checkArgument(
                relativeRowId >= 0 && relativeRowId < Long.MAX_VALUE,
                "R-tree relative row ID must be non-negative and less than Long.MAX_VALUE.");
        BoundingBox envelope = (BoundingBox) key;
        rowCount++;
        firstRow = Math.min(firstRow, relativeRowId);
        lastRow = Math.max(lastRow, relativeRowId);
        if (envelope == null) {
            nulls.add(relativeRowId);
            return;
        }
        nonNulls.add(relativeRowId);
        if (envelope.isEmpty()) {
            return;
        }

        items++;
        bounds = bounds.union(envelope);
        leafEntries.add(new Entry(envelope, relativeRowId));
        try {
            if (leafEntries.size() == pageSize) {
                flushLeafPage();
            }
        } catch (IOException e) {
            try {
                close();
            } catch (IOException closeFailure) {
                e.addSuppressed(closeFailure);
            }
            throw new UncheckedIOException("Failed to write R-tree page.", e);
        }
    }

    @Override
    public List<ResultEntry> finish() {
        checkState(!closed, "R-tree writer is already finished or closed.");
        try (RTreeIndexWriter writer = this) {
            checkState(rowCount > 0, "Should never write an empty R-tree index file.");
            long nullCount = nulls.getLongCardinality();
            long nonNullCount = nonNulls.getLongCardinality();
            // Cardinality detects repeats within each bitmap. The intersection detects repeats
            // across them.
            checkArgument(
                    nullCount + nonNullCount == rowCount
                            && (nullCount == 0
                                    || nonNullCount == 0
                                    || RoaringNavigableMap64.and(nulls, nonNulls).isEmpty()),
                    "Duplicate R-tree source row ID.");
            finishPages();
            int nullBytes = writeBitmap(nulls);
            int nonNullBytes = writeBitmap(nonNulls);
            RTreeIndexFile.Metadata footer =
                    new RTreeIndexFile.Metadata(
                            pageSize,
                            items,
                            nullCount,
                            nonNullCount,
                            firstRow,
                            lastRow,
                            bounds,
                            nullBytes,
                            nonNullBytes);
            checkState(nextPageId == footer.pages, "Unexpected number of R-tree pages.");
            writer.out.write(footer.bytes);
            return Collections.singletonList(new ResultEntry(filePath, rowCount, footer.bytes));
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to write R-tree index.", e);
        }
    }

    private void flushLeafPage() throws IOException {
        leafPages.add(writePage(0, leafEntries));
        leafEntries.clear();
    }

    private void finishPages() throws IOException {
        if (!leafEntries.isEmpty()) {
            flushLeafPage();
        }

        List<Entry> children = leafPages;
        for (int level = 1; children.size() > 1; level++) {
            List<Entry> parents = new ArrayList<>();
            int start = 0;
            while (start < children.size()) {
                int end = start + Math.min(pageSize, children.size() - start);
                parents.add(writePage(level, children.subList(start, end)));
                start = end;
            }
            children.clear();
            children = parents;
        }
    }

    private Entry writePage(int level, List<Entry> page) throws IOException {
        byte[] bytes = new byte[RTreeIndexFile.pageBytes(pageSize)];
        ByteBuffer buffer = ByteBuffer.wrap(bytes);
        buffer.putInt(page.size()).putInt(level);
        BoundingBox pageBounds = BoundingBox.empty();
        for (Entry entry : page) {
            RTreeIndexFile.putBox(buffer, entry.box);
            buffer.putLong(entry.id);
            pageBounds = pageBounds.union(entry.box);
        }
        RTreeIndexFile.checksum(bytes);
        out.write(bytes);
        return new Entry(pageBounds, nextPageId++);
    }

    private int writeBitmap(RoaringNavigableMap64 bitmap) throws IOException {
        if (bitmap.isEmpty()) {
            return 0;
        }
        byte[] encoded = bitmap.serialize();
        int blockSize = Math.addExact(encoded.length, Integer.BYTES);
        CRC32 crc = new CRC32();
        crc.update(encoded, 0, encoded.length);
        out.write(encoded);
        out.write(ByteBuffer.allocate(Integer.BYTES).putInt((int) crc.getValue()).array());
        return blockSize;
    }

    @Override
    public void close() throws IOException {
        if (!closed) {
            closed = true;
            leafEntries.clear();
            leafPages.clear();
            nulls.clear();
            nonNulls.clear();
            out.close();
        }
    }
}
