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

import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.fs.VectoredReadable;
import org.apache.paimon.fs.cache.CachingSeekableInputStream;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.geo.BoundingBox;
import org.apache.paimon.globalindex.GlobalIndexIOMeta;
import org.apache.paimon.globalindex.GlobalIndexResult;
import org.apache.paimon.globalindex.io.GlobalIndexFileReader;
import org.apache.paimon.io.cache.CacheKey;
import org.apache.paimon.io.cache.CacheManager;
import org.apache.paimon.memory.MemorySegment;
import org.apache.paimon.memory.MemorySlice;
import org.apache.paimon.options.MemorySize;
import org.apache.paimon.sst.BlockCache;
import org.apache.paimon.utils.IOUtils;
import org.apache.paimon.utils.LazyField;
import org.apache.paimon.utils.RoaringNavigableMap64;

import javax.annotation.Nullable;

import java.io.Closeable;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.io.UncheckedIOException;
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutionException;

/** Reads the tree pages and row-ID bitmaps in one R-tree index file. */
final class RTreeIndexReader implements Closeable {

    // Each selected file can have its own read in progress, even with the page cache disabled.
    private static final int MAX_BATCH_BYTES = 512 << 10;

    private final RTreeIndexFile.Metadata metadata;
    private final SeekableInputStream input;
    private final int maxBatchPages;
    private final Path path;
    private final PageCache cacheManager;
    private final boolean cacheLeaves;
    private final BlockCache blockCache;
    private final long totalRowCount;
    @Nullable private final RoaringNavigableMap64 rowIdFilter;
    private final LazyField<RoaringNavigableMap64> nullBitmap;
    private final LazyField<RoaringNavigableMap64> nonNullBitmap;

    RTreeIndexReader(
            GlobalIndexFileReader fileReader,
            GlobalIndexIOMeta file,
            RTreeIndexFile.Metadata metadata,
            PageCache cacheManager,
            long totalRowCount,
            @Nullable RoaringNavigableMap64 rowIdFilter)
            throws IOException {
        this.metadata = metadata;
        this.path = file.filePath();
        this.cacheManager = cacheManager;
        int pageBytes = RTreeIndexFile.pageBytes(metadata.pageSize);
        this.cacheLeaves = cacheManager.canFitPage(pageBytes, false);
        this.totalRowCount = totalRowCount;
        this.rowIdFilter = rowIdFilter;
        this.input = fileReader.getInputStream(file);
        this.blockCache = new BlockCache(file.filePath(), input, cacheManager);
        try {
            // The disk cache otherwise reloads the same block for every leaf. A plain
            // local file already handles single-page reads cheaply.
            if (input instanceof VectoredReadable
                    && !(input instanceof LocalFileIO.LocalSeekableInputStream)) {
                int budget =
                        Math.min(
                                MAX_BATCH_BYTES,
                                ((VectoredReadable) input).batchSizeForVectorReads());
                maxBatchPages = Math.max(1, Math.min(64, budget / pageBytes));
            } else {
                maxBatchPages = 1;
            }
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
            checkInterrupted();
            PageRef node = pending.pop();
            if (node.level == 0) {
                scanLeaf(readLeaf(node, pending, pageBytes), query, result);
                continue;
            }
            MemorySlice block =
                    blockCache.getBlockSlice(
                            node.id * pageBytes, pageBytes, RTreeIndexReader::verifiedBlock, true);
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
            MemorySlice page = load.await();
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
        node.key = CacheKey.forPosition(path, node.id * bytes, bytes, false);
        if (cacheLeaves) {
            node.page = cacheManager.getPageSliceIfPresent(node.key);
            if (node.page != null) {
                return false;
            }
        }
        PageLoad load = new PageLoad();
        PageLoad other = cacheManager.loading.putIfAbsent(node.key, load);
        if (other != null) {
            node.loading = other;
            return false;
        }
        node.loading = load;
        if (cacheLeaves) {
            // Another reader may have published the page between lookup and reservation.
            node.page = cacheManager.getPageSliceIfPresent(node.key);
            if (node.page != null) {
                release(node);
                return false;
            }
        }
        return true;
    }

    private void release(PageRef node) {
        cacheManager.loading.remove(node.key, node.loading);
        node.loading.complete(node.page);
    }

    private MemorySlice loadPages(PageRef first, @Nullable ArrayDeque<PageRef> pending, int bytes)
            throws IOException {
        // Only reserve a contiguous prefix that can be fetched by the current worker in
        // one call. Never wait on another load while holding our own reservations.
        List<PageRef> siblings = null;
        try {
            long offset = first.id * bytes;
            if (maxBatchPages > 1 && pending != null && !pending.isEmpty()) {
                int remaining = MAX_BATCH_BYTES - (int) (offset % MAX_BATCH_BYTES);
                if (input instanceof CachingSeekableInputStream) {
                    // A point lookup sharing this batch must not wait for another cache block.
                    // A leaf that straddles a block boundary is always read on its own.
                    int blockBytes = ((CachingSeekableInputStream) input).cacheBlockSize();
                    remaining = Math.min(remaining, blockBytes - (int) (offset % blockBytes));
                }
                int limit = Math.min(maxBatchPages, remaining / bytes);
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
            if (input instanceof VectoredReadable) {
                ((VectoredReadable) input).preadFully(offset, data, 0, data.length);
            } else {
                synchronized (input) {
                    input.seek(offset);
                    IOUtils.readFully(input, data);
                }
            }
            for (int i = 0; i < count; i++) {
                PageRef node = i == 0 ? first : siblings.get(i - 1);
                publish(node, data, i * bytes, bytes);
            }
            return first.page;
        } catch (Throwable failure) {
            if (siblings == null || siblings.isEmpty()) {
                first.loading.fail(failure);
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
            if (cacheLeaves) {
                // The page cache weighs each entry separately. A slice of a batch would
                // keep the entire buffer alive after the other pages are evicted.
                node.page =
                        cacheManager.getPageSlice(
                                node.key,
                                key ->
                                        data.length == bytes
                                                ? data
                                                : Arrays.copyOfRange(data, start, start + bytes),
                                RTreeIndexReader::verifiedBlock);
            } else {
                RTreeIndexFile.verify(data, start, bytes);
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

    private static final class PageLoad extends CompletableFuture<MemorySlice> {
        @Nullable private PageLoad retry;

        private void fail(Throwable failure) {
            // Cancellation belongs to the loader. Let the owner release its claim in
            // finally before waking others to retry with their own streams.
            if (!cancelled(failure)) {
                completeExceptionally(failure);
            }
        }

        private static boolean cancelled(Throwable failure) {
            for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
                if (cause instanceof ClosedChannelException
                        || cause instanceof InterruptedException
                        || cause instanceof CancellationException) {
                    return true;
                }
                // The client may already have cleared the interrupt flag. A socket timeout
                // also extends InterruptedIOException but is a failure of the shared read.
                if (cause instanceof InterruptedIOException
                        && !(cause instanceof SocketTimeoutException)) {
                    return true;
                }
            }
            return false;
        }

        @Nullable
        private MemorySlice await() throws InterruptedIOException {
            try {
                return get();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new InterruptedIOException("Interrupted waiting for an R-tree page.");
            } catch (ExecutionException e) {
                throw new CompletionException(e.getCause());
            }
        }
    }

    /** Readers of one indexer share resident pages and outstanding leaf reads. */
    static final class PageCache extends CacheManager {
        private final ConcurrentMap<CacheKey, PageLoad> loading = new ConcurrentHashMap<>();

        PageCache(MemorySize size, double highPriorityPoolRatio) {
            super(size, highPriorityPoolRatio);
        }
    }

    private static final class PageRef {
        private final long id;
        private final int level;
        @Nullable private MemorySlice page;
        @Nullable private CacheKey key;
        @Nullable private PageLoad loading;

        private PageRef(long id, int level) {
            this.id = id;
            this.level = level;
        }
    }
}
