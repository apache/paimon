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

import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.geo.BoundingBox;
import org.apache.paimon.globalindex.GlobalIndexIOMeta;
import org.apache.paimon.globalindex.GlobalIndexResult;
import org.apache.paimon.globalindex.io.GlobalIndexFileReader;
import org.apache.paimon.io.cache.CacheManager;
import org.apache.paimon.memory.MemorySlice;
import org.apache.paimon.sst.BlockCache;
import org.apache.paimon.utils.IOUtils;
import org.apache.paimon.utils.LazyField;
import org.apache.paimon.utils.RoaringNavigableMap64;

import javax.annotation.Nullable;

import java.io.Closeable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.ArrayDeque;
import java.util.Optional;

/** Reads the tree pages and row-ID bitmaps in one R-tree index file. */
final class RTreeIndexReader implements Closeable {

    private final RTreeIndexFile.Metadata metadata;
    private final SeekableInputStream input;
    private final BlockCache blockCache;
    private final long totalRowCount;
    @Nullable private final RoaringNavigableMap64 rowIdFilter;
    private final LazyField<RoaringNavigableMap64> nullBitmap;
    private final LazyField<RoaringNavigableMap64> nonNullBitmap;

    RTreeIndexReader(
            GlobalIndexFileReader fileReader,
            GlobalIndexIOMeta file,
            RTreeIndexFile.Metadata metadata,
            CacheManager cacheManager,
            long totalRowCount,
            @Nullable RoaringNavigableMap64 rowIdFilter)
            throws IOException {
        this.metadata = metadata;
        this.totalRowCount = totalRowCount;
        this.rowIdFilter = rowIdFilter;
        this.input = fileReader.getInputStream(file);
        this.blockCache = new BlockCache(file.filePath(), input, cacheManager);
        try {
            MemorySlice expected = MemorySlice.wrap(metadata.bytes);
            MemorySlice footer =
                    blockCache.getBlockSlice(
                            file.fileSize() - RTreeIndexFile.FOOTER_SIZE,
                            RTreeIndexFile.FOOTER_SIZE,
                            bytes -> verifiedFooter(MemorySlice.wrap(bytes), expected),
                            true);
            // A cache hit skips the loader and must match this reader's container metadata.
            verifiedFooter(footer, expected);
        } catch (RuntimeException e) {
            IOUtils.closeQuietly(input);
            if (e instanceof UncheckedIOException) {
                throw ((UncheckedIOException) e).getCause();
            }
            throw e;
        }
        nullBitmap =
                new LazyField<>(
                        () ->
                                readBitmap(
                                        metadata.rowsOffset(), metadata.nullsSize, metadata.nulls));
        nonNullBitmap =
                new LazyField<>(
                        () ->
                                readBitmap(
                                        metadata.rowsOffset() + metadata.nullsSize,
                                        metadata.nonNullsSize,
                                        metadata.nonNulls));
    }

    Optional<GlobalIndexResult> visitIsNull() {
        return bitmapResult(nullBitmap.get());
    }

    Optional<GlobalIndexResult> visitIsNotNull() {
        return bitmapResult(nonNullBitmap.get());
    }

    private Optional<GlobalIndexResult> bitmapResult(RoaringNavigableMap64 rows) {
        return Optional.of(
                GlobalIndexResult.create(
                        rowIdFilter == null ? rows : RoaringNavigableMap64.and(rows, rowIdFilter)));
    }

    Optional<GlobalIndexResult> visitBBoxIntersects(BoundingBox query) {
        try {
            return Optional.of(GlobalIndexResult.create(searchTree(query)));
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to search R-tree index.", e);
        }
    }

    private RoaringNavigableMap64 searchTree(BoundingBox query) throws IOException {
        RoaringNavigableMap64 result = new RoaringNavigableMap64();
        if (metadata.pages == 0) {
            return result;
        }
        ArrayDeque<PageRef> pending = new ArrayDeque<>();
        RoaringNavigableMap64 children = new RoaringNavigableMap64();
        int pageBytes = RTreeIndexFile.pageBytes(metadata.pageSize);
        pending.push(new PageRef(metadata.pages - 1, metadata.levelCounts.length - 1));
        while (!pending.isEmpty()) {
            PageRef node = pending.pop();
            MemorySlice block =
                    blockCache.getBlockSlice(
                            node.id * pageBytes,
                            pageBytes,
                            RTreeIndexReader::verifiedBlock,
                            node.level > 0);
            ByteBuffer page = block.segment().wrap(block.offset(), block.length());
            int count = page.getInt();
            int level = page.getInt();
            if (count < 1 || count > metadata.pageSize || level != node.level) {
                throw new IOException("Invalid R-tree page header.");
            }
            int entriesStart = page.position();
            for (int i = 0; i < count; i++) {
                if (level > 0) {
                    // Push children in reverse so the stack visits siblings in file order.
                    page.position(entriesStart + (count - 1 - i) * RTreeIndexFile.ENTRY_BYTES);
                }
                BoundingBox box = RTreeIndexFile.getBox(page);
                long id = page.getLong();
                if (level == 0) {
                    validateRow(id);
                    if (query.intersects(box)
                            && (rowIdFilter == null || rowIdFilter.contains(id))) {
                        result.add(id);
                    }
                } else {
                    if (id < 0 || id >= node.id || children.contains(id)) {
                        throw new IOException("Invalid R-tree child page.");
                    }
                    children.add(id);
                    if (query.intersects(box)) {
                        pending.push(new PageRef(id, level - 1));
                    }
                }
            }
        }
        return result;
    }

    private RoaringNavigableMap64 readBitmap(long offset, int length, long count) {
        RoaringNavigableMap64 rows = new RoaringNavigableMap64();
        if (length == 0) {
            return rows;
        }
        MemorySlice block =
                blockCache.getBlockSlice(offset, length, RTreeIndexReader::verifiedBlock, false);
        try {
            rows.deserialize(block.getHeapMemory(), block.offset(), length - Integer.BYTES);
            if (rows.getLongCardinality() != count) {
                throw new IOException("Invalid R-tree bitmap row count.");
            }
            validateRow(rows.iterator().next());
            validateRow(rows.last());
            return rows;
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to read R-tree bitmap.", e);
        }
    }

    private void validateRow(long id) throws IOException {
        if (id < metadata.firstRow || id > metadata.lastRow || id >= totalRowCount) {
            throw new IOException("Invalid R-tree row ID.");
        }
    }

    private static MemorySlice verifiedFooter(MemorySlice footer, MemorySlice expected) {
        if (!footer.equals(expected)) {
            throw new UncheckedIOException(
                    new IOException("R-tree file footer disagrees with container metadata."));
        }
        // Reuse the metadata copy so the loading reader's second check is an identity comparison.
        return expected;
    }

    private static MemorySlice verifiedBlock(byte[] bytes) {
        try {
            RTreeIndexFile.verify(bytes);
            return MemorySlice.wrap(bytes);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public void close() throws IOException {
        input.close();
    }

    private static final class PageRef {
        private final long id;
        private final int level;

        private PageRef(long id, int level) {
            this.id = id;
            this.level = level;
        }
    }
}
