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

import org.apache.paimon.data.InternalRow;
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
import java.util.Comparator;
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
 *        | Footer (88 bytes)        |----> Checked on file open
 *        +--------------------------+
 *        | Non-NULL row-ID bitmap   |----> IS NOT NULL lookup
 *        +--------------------------+
 *        | NULL row-ID bitmap       |----> IS NULL lookup
 *        +--------------------------+
 *        | P6      Root page        |----> Spatial lookup starts here
 *        +--------------------------+----+
 *        | P5      Branch page      |    |
 *        +--------------------------+    |
 *        | P4, P3  Leaf pages       |    +--> Follow intersecting child boxes
 *        +--------------------------+    |
 *        | P2      Branch page      |    |
 *        +--------------------------+    |
 *        | P1, P0  Leaf pages       |    |
 * Byte 0 +--------------------------+----+
 * </pre>
 *
 * <pre>
 * File order, from byte 0 to EOF
 *
 * [P0][P1][P2][P3][P4][P5][P6] [NULL row IDs][non-NULL row IDs] [footer]
 *  |------ tree pages -------| |------ Roaring bitmaps -------| 88 bytes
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
 *                 P2 (branch)   P5 (branch)      entry = (child bbox, child page ID)
 *                  /     \       /     \
 *                P0      P1    P3      P4        entry = (geometry bbox, relative row ID)
 * </pre>
 *
 * <p><b>Write.</b> Engines supply entries in Hilbert order. Direct WKB input is sorted per file.
 * Once P0 and P1 have been written, their bounding boxes and page IDs fill P2, so P2 is appended
 * before P3. Only one unfinished page per level is needed during packing. {@link #finish()} flushes
 * partial pages, then writes the two row-ID bitmaps and the footer. A NULL geometry contributes
 * only to the NULL bitmap, and an empty geometry contributes only to the non-NULL bitmap.
 *
 * <p><b>Read.</b> The manifest holds a copy of the footer so the reader can prune files by bounding
 * box. On opening a file it checks the footer at EOF. The last page of a non-empty tree is its
 * root. A query intersecting only P2's branch descends from P6 to P2, then tests the child boxes
 * there before reading P0 or P1. Each page starts at {@code pageId * (12 + 40 * pageCapacity)}. For
 * a null predicate the footer's bitmap lengths let the reader go straight to the requested bitmap.
 */
public final class RTreeIndexWriter implements GlobalIndexSingleColumnWriter, Closeable {

    private final GlobalIndexFileWriter files;
    private final int pageSize;
    @Nullable private final List<UnsortedLeaf> unsorted;
    private final List<List<Entry>> pending = new ArrayList<>();
    private final RoaringNavigableMap64 nulls = new RoaringNavigableMap64();
    private final RoaringNavigableMap64 nonNulls = new RoaringNavigableMap64();

    @Nullable private PositionOutputStream output;
    private String filePath;
    private int items;
    private int rowCount;
    private int nextPageId;
    private long firstRow = Long.MAX_VALUE;
    private long lastRow = -1;
    private BoundingBox bounds = BoundingBox.empty();
    private boolean duplicateIds;
    private boolean finished;

    RTreeIndexWriter(GlobalIndexFileWriter files, int pageSize, boolean presorted) {
        this.files = files;
        this.pageSize = pageSize;
        this.unsorted = presorted ? null : new ArrayList<>();
    }

    @Override
    public void write(@Nullable Object key, long relativeRowId) {
        checkState(!finished, "R-tree writer is already finished or closed.");
        checkArgument(
                relativeRowId >= 0 && relativeRowId < Long.MAX_VALUE,
                "R-tree relative row ID must be non-negative and less than Long.MAX_VALUE.");
        checkState(
                rowCount < Integer.MAX_VALUE,
                "R-tree source row count exceeds the footer's 32-bit range.");
        BoundingBox envelope =
                key == null
                        ? null
                        : unsorted == null
                                ? RTreeIndexKeyExtractor.bounds((InternalRow) key)
                                : BoundingBox.fromWkb((byte[]) key);
        duplicateIds |= nulls.contains(relativeRowId) || nonNulls.contains(relativeRowId);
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
        Entry leaf = new Entry(envelope, relativeRowId);
        if (unsorted != null) {
            unsorted.add(new UnsortedLeaf(leaf));
            return;
        }
        try {
            addEntry(0, leaf);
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
        checkState(!finished, "R-tree writer is already finished or closed.");
        finished = true;
        if (rowCount == 0) {
            return Collections.emptyList();
        }
        try (RTreeIndexWriter writer = this) {
            checkArgument(!duplicateIds, "Duplicate R-tree source row ID.");
            if (unsorted != null) {
                for (UnsortedLeaf entry : unsorted) {
                    BoundingBox box = entry.leaf.box;
                    entry.key =
                            RTreeIndexKeyExtractor.hilbertKey(
                                    box.minX(),
                                    box.minY(),
                                    box.maxX(),
                                    box.maxY(),
                                    bounds.minX(),
                                    bounds.minY(),
                                    bounds.maxX(),
                                    bounds.maxY());
                }
                unsorted.sort(
                        Comparator.comparingInt((UnsortedLeaf entry) -> entry.key)
                                .thenComparingLong(entry -> entry.leaf.id));
                for (UnsortedLeaf entry : unsorted) {
                    addEntry(0, entry.leaf);
                }
                unsorted.clear();
            }
            finishPages();
            int nullBytes = writeBitmap(nulls);
            int nonNullBytes = writeBitmap(nonNulls);
            RTreeIndexFile.Metadata footer =
                    new RTreeIndexFile.Metadata(
                            pageSize,
                            items,
                            nulls.getIntCardinality(),
                            nonNulls.getIntCardinality(),
                            firstRow,
                            lastRow,
                            bounds,
                            nullBytes,
                            nonNullBytes);
            checkState(nextPageId == footer.pages, "Unexpected number of R-tree pages.");
            writer.output().write(footer.bytes);
            return Collections.singletonList(
                    new ResultEntry(filePath, footer.rowCount(), footer.bytes));
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to write R-tree index.", e);
        }
    }

    private void addEntry(int level, Entry entry) throws IOException {
        if (pending.size() == level) {
            pending.add(new ArrayList<>());
        }
        List<Entry> page = pending.get(level);
        page.add(entry);
        if (page.size() == pageSize) {
            flushPage(level, page);
        }
    }

    private void finishPages() throws IOException {
        for (int level = 0; level < pending.size(); level++) {
            List<Entry> page = pending.get(level);
            if (page.isEmpty()) {
                continue;
            }
            if (level > 0 && level == pending.size() - 1 && page.size() == 1) {
                // The single summary points to the root page already written.
                break;
            }
            flushPage(level, page);
        }
    }

    private void flushPage(int level, List<Entry> page) throws IOException {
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
        output().write(bytes);
        page.clear();
        addEntry(level + 1, new Entry(pageBounds, nextPageId++));
    }

    private int writeBitmap(RoaringNavigableMap64 bitmap) throws IOException {
        if (bitmap.isEmpty()) {
            return 0;
        }
        byte[] encoded = bitmap.serialize();
        int blockSize = Math.addExact(encoded.length, Integer.BYTES);
        CRC32 crc = new CRC32();
        crc.update(encoded, 0, encoded.length);
        PositionOutputStream stream = output();
        stream.write(encoded);
        stream.write(ByteBuffer.allocate(Integer.BYTES).putInt((int) crc.getValue()).array());
        return blockSize;
    }

    private PositionOutputStream output() throws IOException {
        if (output == null) {
            filePath = files.newFilePath("rtree");
            output = files.newOutputStream(filePath);
        }
        return output;
    }

    @Override
    public void close() throws IOException {
        finished = true;
        pending.clear();
        if (unsorted != null) {
            unsorted.clear();
        }
        nulls.clear();
        nonNulls.clear();
        PositionOutputStream stream = output;
        output = null;
        if (stream != null) {
            stream.close();
        }
    }

    private static final class UnsortedLeaf {
        private final Entry leaf;
        private int key;

        private UnsortedLeaf(Entry leaf) {
            this.leaf = leaf;
        }
    }
}
