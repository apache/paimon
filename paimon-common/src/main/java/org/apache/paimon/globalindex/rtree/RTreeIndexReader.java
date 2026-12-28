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

import org.apache.paimon.fs.LazySeekableInputStream;
import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.fs.VectoredReadable;
import org.apache.paimon.fs.cache.CachingSeekableInputStream;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.geo.BoundingBox;
import org.apache.paimon.globalindex.GlobalIndexCache;
import org.apache.paimon.globalindex.GlobalIndexIOMeta;
import org.apache.paimon.globalindex.GlobalIndexResult;
import org.apache.paimon.globalindex.io.GlobalIndexFileReader;
import org.apache.paimon.globalindex.rtree.RTreePageLoads.PageLoad;
import org.apache.paimon.io.cache.FileReadCache;
import org.apache.paimon.memory.MemorySegment;
import org.apache.paimon.memory.MemorySlice;
import org.apache.paimon.utils.IOUtils;
import org.apache.paimon.utils.LazyField;
import org.apache.paimon.utils.RoaringNavigableMap64;

import javax.annotation.Nullable;

import java.io.Closeable;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;

/** Reads the tree pages and row-ID bitmaps in one R-tree index file. */
final class RTreeIndexReader implements Closeable {

    // Each selected file can have its own read in progress, even with the page cache disabled.
    private static final int MAX_BATCH_BYTES = 512 << 10;

    private final RTreeIndexFile.Metadata metadata;
    private final LazySeekableInputStream input;
    private final GlobalIndexIOMeta file;
    private final FileReadCache content;
    private final RTreePageLoads loads;
    private final boolean cacheLeaves;
    private final FileReadCache directories;
    private final long totalRowCount;
    @Nullable private final RoaringNavigableMap64 rowIdFilter;
    private final LazyField<RoaringNavigableMap64> nullBitmap;
    private final LazyField<RoaringNavigableMap64> nonNullBitmap;

    RTreeIndexReader(
            GlobalIndexFileReader fileReader,
            GlobalIndexIOMeta file,
            RTreeIndexFile.Metadata metadata,
            GlobalIndexCache cache,
            long totalRowCount,
            @Nullable RoaringNavigableMap64 rowIdFilter)
            throws IOException {
        this.metadata = metadata;
        this.file = file;
        this.content = cache.content();
        this.loads = cache.rtreePageLoads();
        this.cacheLeaves =
                RTreeIndexFile.pageBytes(metadata.pageSize)
                        <= content.maxBytes() - FileReadCache.Key.overhead(file.filePath());
        this.totalRowCount = totalRowCount;
        this.rowIdFilter = rowIdFilter;
        this.input = new LazySeekableInputStream(() -> fileReader.getInputStream(file));
        this.directories = cache.metadata();
        try {
            MemorySlice footer =
                    readBlock(
                            directories,
                            file.fileSize() - RTreeIndexFile.FOOTER_SIZE,
                            RTreeIndexFile.FOOTER_SIZE);
            // The physical footer is shared. The expected manifest belongs to this reader.
            if (!footer.equals(MemorySlice.wrap(metadata.bytes))) {
                throw new IOException("R-tree file footer disagrees with container metadata.");
            }
        } catch (IOException | RuntimeException e) {
            IOUtils.closeQuietly(input);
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
            checkInterrupted();
            PageRef node = pending.pop();
            if (node.level == 0) {
                scanLeaf(readLeaf(node, pending, pageBytes), query, result);
                continue;
            }
            MemorySlice block = readBlock(directories, node.id * pageBytes, pageBytes);
            ByteBuffer page = block.segment().wrap(block.offset(), block.length());
            int count = page.getInt();
            int level = page.getInt();
            if (count < 1 || count > metadata.pageSize || level != node.level) {
                throw new IOException("Invalid R-tree page header.");
            }
            int entriesStart = page.position();
            for (int i = count - 1; i >= 0; i--) {
                // Push children in reverse so the stack visits siblings in file order.
                page.position(entriesStart + i * RTreeIndexFile.ENTRY_BYTES);
                BoundingBox box = RTreeIndexFile.getBox(page);
                long id = page.getLong();
                if (id < 0 || id >= node.id || children.contains(id)) {
                    throw new IOException("Invalid R-tree child page.");
                }
                children.add(id);
                if (query.intersects(box)) {
                    pending.push(new PageRef(id, level - 1));
                }
            }
        }
        checkInterrupted();
        return result;
    }

    // Read the five fixed-width fields directly. Validate even filtered-out entries,
    // just as RTreeIndexFile.getBox and validateRow do for the object representation.
    private void scanLeaf(MemorySlice block, BoundingBox query, RoaringNavigableMap64 result)
            throws IOException {
        MemorySegment page = block.segment();
        int count = page.getIntBigEndian(block.offset());
        if (count < 1
                || count > metadata.pageSize
                || page.getIntBigEndian(block.offset() + Integer.BYTES) != 0) {
            throw new IOException("Invalid R-tree page header.");
        }
        int offset = block.offset() + 2 * Integer.BYTES;
        for (int i = 0; i < count; i++, offset += RTreeIndexFile.ENTRY_BYTES) {
            double minX = page.getDoubleBigEndian(offset);
            double minY = page.getDoubleBigEndian(offset + 8);
            double maxX = page.getDoubleBigEndian(offset + 16);
            double maxY = page.getDoubleBigEndian(offset + 24);
            validateBounds(minX, minY, maxX, maxY);
            long id = page.getLongBigEndian(offset + 32);
            validateRow(id);
            if (minX <= query.maxX()
                    && maxX >= query.minX()
                    && minY <= query.maxY()
                    && maxY >= query.minY()
                    && (rowIdFilter == null || rowIdFilter.contains(id))) {
                result.add(id);
            }
        }
    }

    private static void validateBounds(double minX, double minY, double maxX, double maxY)
            throws IOException {
        if (!(minX <= maxX
                && minY <= maxY
                && Double.isFinite(minX)
                && Double.isFinite(minY)
                && Double.isFinite(maxX)
                && Double.isFinite(maxY))) {
            throw new IOException("Invalid R-tree bounding box.");
        }
    }

    private static void checkInterrupted() throws InterruptedIOException {
        if (Thread.currentThread().isInterrupted()) {
            throw new InterruptedIOException("Interrupted reading R-tree pages.");
        }
    }

    private MemorySlice readLeaf(PageRef node, ArrayDeque<PageRef> pending, int bytes)
            throws IOException {
        if (node.page == null && node.loading == null && claim(node, bytes)) {
            return loadPages(node, pending, bytes);
        }
        if (node.page != null) {
            return node.page;
        }
        // A cancelled or ambiguous batch failure is not proof that this page is bad.
        // Link all waiters to the same single-page retry, even if that retry is cancelled.
        PageLoad load = node.loading;
        while (true) {
            MemorySlice page = load.await(input);
            if (page != null) {
                return page;
            }
            checkInterrupted();
            PageRef retry;
            synchronized (load) {
                if (load.retry != null) {
                    load = load.retry;
                    continue;
                }
                retry = new PageRef(node.id, node.level);
                boolean owner = claim(retry, bytes);
                if (retry.page != null) {
                    return retry.page;
                }
                load.retry = retry.loading;
                if (!owner) {
                    load = retry.loading;
                    continue;
                }
            }
            return loadPages(retry, null, bytes);
        }
    }

    // Reserve a miss without holding the cache's mapping lock during I/O. A page too
    // large for the cache can still serve readers waiting on this same read.
    private boolean claim(PageRef node, int bytes) {
        node.key = key(node.id * bytes, bytes);
        if (cacheLeaves) {
            node.page = content.get(node.key);
            if (node.page != null) {
                return false;
            }
        }
        PageLoad load = new PageLoad();
        PageLoad other = loads.loading.putIfAbsent(node.key, load);
        if (other != null) {
            node.loading = other;
            return false;
        }
        node.loading = load;
        if (cacheLeaves) {
            // Another reader may have published the page between lookup and reservation.
            node.page = content.get(node.key);
            if (node.page != null) {
                release(node);
                return false;
            }
        }
        return true;
    }

    private void release(PageRef node) {
        loads.loading.remove(node.key, node.loading);
        node.loading.complete(node.page);
    }

    private int batchLimit(long offset, int bytes) throws IOException {
        SeekableInputStream stream = input.delegate();
        // Plain local files already handle single-page reads cheaply.
        if (!(stream instanceof VectoredReadable)
                || stream instanceof LocalFileIO.LocalSeekableInputStream) {
            return 1;
        }
        int remaining = MAX_BATCH_BYTES - (int) (offset % MAX_BATCH_BYTES);
        if (stream instanceof CachingSeekableInputStream) {
            // A point lookup sharing this batch must not wait for another cache block.
            // A leaf that straddles a block boundary is always read on its own.
            int blockBytes = ((CachingSeekableInputStream) stream).cacheBlockSize();
            remaining = Math.min(remaining, blockBytes - (int) (offset % blockBytes));
        }
        int budget = Math.min(remaining, ((VectoredReadable) stream).batchSizeForVectorReads());
        return Math.max(1, Math.min(64, budget / bytes));
    }

    private MemorySlice loadPages(PageRef first, @Nullable ArrayDeque<PageRef> pending, int bytes)
            throws IOException {
        // Only reserve a contiguous prefix that can be fetched by the current worker in
        // one call. Never wait on another load while holding our own reservations.
        List<PageRef> siblings = null;
        try {
            long offset = first.id * bytes;
            if (pending != null && !pending.isEmpty()) {
                int limit = batchLimit(offset, bytes);
                int count = 1;
                for (PageRef next : pending) {
                    if (count >= limit || next.level != 0 || next.id != first.id + count) {
                        break;
                    }
                    if (siblings == null) {
                        siblings = new ArrayList<>(Math.min(limit - 1, pending.size()));
                    }
                    if (!claim(next, bytes)) {
                        break;
                    }
                    siblings.add(next);
                    count++;
                }
            }

            int count = 1 + (siblings == null ? 0 : siblings.size());
            byte[] data = new byte[count * bytes];
            input.preadFully(offset, data, 0, data.length);
            for (int i = 0; i < count; i++) {
                PageRef node = i == 0 ? first : siblings.get(i - 1);
                publish(node, data, i * bytes, bytes);
            }
            return first.page;
        } catch (Throwable failure) {
            if (siblings == null || siblings.isEmpty()) {
                // A retry must never claim the failed load itself.
                loads.loading.remove(first.key, first.loading);
                first.loading.failRead(failure, input);
            }
            throw failure;
        } finally {
            release(first);
            if (siblings != null) {
                for (PageRef node : siblings) {
                    release(node);
                }
            }
        }
    }

    private void publish(PageRef node, byte[] data, int start, int bytes) throws IOException {
        try {
            RTreeIndexFile.verify(data, start, bytes);
            if (cacheLeaves) {
                // Do not pin the rest of a batch after sibling pages are evicted.
                node.page =
                        MemorySlice.wrap(
                                data.length == bytes
                                        ? data
                                        : Arrays.copyOfRange(data, start, start + bytes));
                content.put(node.key, node.page, bytes);
            } else {
                node.page = MemorySlice.wrap(data).slice(start, bytes);
            }
            node.loading.complete(node.page);
        } catch (Throwable failure) {
            // Checksum failures belong to this page alone.
            node.loading.fail(failure);
            throw failure;
        }
    }

    private RoaringNavigableMap64 readBitmap(long offset, int length, long count) {
        RoaringNavigableMap64 rows = new RoaringNavigableMap64();
        if (length == 0) {
            return rows;
        }
        try {
            MemorySlice block = readBlock(content, offset, length);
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

    private FileReadCache.Key<MemorySlice> key(long offset, int bytes) {
        return new FileReadCache.Key<>(
                file.filePath(), file.fileSize(), MemorySlice.class, offset, bytes, 0);
    }

    private MemorySlice readBlock(FileReadCache pool, long offset, int length) throws IOException {
        FileReadCache.Key<MemorySlice> key = key(offset, length);
        MemorySlice cached = pool.get(key);
        if (cached != null) {
            return cached;
        }
        // A cancelled reader must be able to leave a cold catalog load independently.
        // Use the same interruptible reservations as leaves instead of joining a shared future.
        while (true) {
            checkInterrupted();
            PageLoad load = new PageLoad();
            PageLoad other = loads.loading.putIfAbsent(key, load);
            if (other != null) {
                MemorySlice block = other.await(input);
                if (block != null) {
                    return block;
                }
                continue;
            }
            MemorySlice block = null;
            try {
                block = pool.get(key);
                if (block == null) {
                    byte[] data = new byte[length];
                    try {
                        input.preadFully(offset, data, 0, length);
                    } catch (Throwable e) {
                        loads.loading.remove(key, load);
                        load.failRead(e, input);
                        throw e;
                    }
                    RTreeIndexFile.verify(data);
                    block = MemorySlice.wrap(data);
                    pool.put(key, block, length);
                }
                return block;
            } catch (Throwable failure) {
                load.fail(failure);
                throw failure;
            } finally {
                loads.loading.remove(key, load);
                load.complete(block);
            }
        }
    }

    @Override
    public void close() throws IOException {
        input.close();
    }

    private static final class PageRef {
        private final long id;
        private final int level;
        @Nullable private MemorySlice page;
        @Nullable private FileReadCache.Key<MemorySlice> key;
        @Nullable private PageLoad loading;

        private PageRef(long id, int level) {
            this.id = id;
            this.level = level;
        }
    }
}
