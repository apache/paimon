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
import org.apache.paimon.geo.BoundingBox;
import org.apache.paimon.globalindex.GlobalIndexIOMeta;
import org.apache.paimon.globalindex.GlobalIndexReader;
import org.apache.paimon.globalindex.GlobalIndexResult;
import org.apache.paimon.globalindex.io.GlobalIndexFileReader;
import org.apache.paimon.globalindex.rtree.RTreeIndexReader.PageCache;
import org.apache.paimon.predicate.FieldRef;
import org.apache.paimon.types.DataField;
import org.apache.paimon.utils.IOUtils;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.RoaringNavigableMap64;

import javax.annotation.Nullable;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.stream.Collectors;

import static org.apache.paimon.utils.FutureUtils.completedExceptionally;
import static org.apache.paimon.utils.Preconditions.checkState;

/** Prunes spatial files by metadata and delegates lookups to lazy physical readers. */
final class LazyFilteredRTreeReader implements GlobalIndexReader {

    // CompletableFuture's default executor starts a new thread per completion on small JVMs.
    // A work-stealing pool also permits a callback to wait for another query's completion.
    private static final Executor COMPLETIONS =
            ForkJoinPool.getCommonPoolParallelism() > 1
                    ? ForkJoinPool.commonPool()
                    : new ForkJoinPool(1);

    private final DataField field;
    private final GlobalIndexFileReader fileReader;
    private final PageCache cacheManager;
    private final long totalRowCount;
    private final ExecutorService executor;
    private final Map<Path, RTreeIndexReader> readerCache = new ConcurrentHashMap<>();
    private final ReentrantReadWriteLock lifecycleLock = new ReentrantReadWriteLock();
    private volatile boolean closed;
    @Nullable private final RoaringNavigableMap64 rowIdFilter;
    private final Map<GlobalIndexIOMeta, RTreeIndexFile.Metadata> candidates =
            new LinkedHashMap<>();

    LazyFilteredRTreeReader(
            DataField field,
            GlobalIndexFileReader fileReader,
            List<GlobalIndexIOMeta> files,
            long totalRowCount,
            @Nullable List<Range> rowRanges,
            ExecutorService executor,
            PageCache cacheManager) {
        if (totalRowCount < 0) {
            throw new IllegalArgumentException(
                    "Total row count must be non-negative, but was " + totalRowCount + ".");
        }
        this.field = field;
        this.fileReader = fileReader;
        this.cacheManager = cacheManager;
        this.totalRowCount = totalRowCount;
        this.executor = executor;
        this.rowIdFilter =
                rowRanges == null ? null : GlobalIndexResult.fromRanges(rowRanges).results();
        for (GlobalIndexIOMeta file : files) {
            RTreeIndexFile.Metadata meta = RTreeIndexFile.Metadata.read(file, totalRowCount);
            if (rowRanges == null
                    || rowRanges.stream()
                            .anyMatch(
                                    range ->
                                            Range.intersect(
                                                    range.from,
                                                    range.to,
                                                    meta.firstRow,
                                                    meta.lastRow))) {
                candidates.put(file, meta);
            }
        }
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitBBoxIntersects(
            FieldRef fieldRef, double minX, double minY, double maxX, double maxY) {
        if (!RTreeGlobalIndexerFactory.matchesField(field, fieldRef)) {
            return unsupported();
        }
        BoundingBox query = BoundingBox.of(minX, minY, maxX, maxY);
        return visitSelectedFiles(
                selectFiles(meta -> meta.items > 0 && query.intersects(meta.bounds)),
                reader -> reader.visitBBoxIntersects(query));
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitIsNull(FieldRef fieldRef) {
        if (!RTreeGlobalIndexerFactory.matchesField(field, fieldRef)) {
            return unsupported();
        }
        return visitSelectedFiles(
                selectFiles(meta -> meta.nulls > 0), RTreeIndexReader::visitIsNull);
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitIsNotNull(FieldRef fieldRef) {
        if (!RTreeGlobalIndexerFactory.matchesField(field, fieldRef)) {
            return unsupported();
        }
        return visitSelectedFiles(
                selectFiles(meta -> meta.nonNulls > 0), RTreeIndexReader::visitIsNotNull);
    }

    private List<GlobalIndexIOMeta> selectFiles(Predicate<RTreeIndexFile.Metadata> filter) {
        return candidates.entrySet().stream()
                .filter(entry -> filter.test(entry.getValue()))
                .map(Map.Entry::getKey)
                .collect(Collectors.toList());
    }

    private RTreeIndexReader openReader(GlobalIndexIOMeta file) {
        try {
            return new RTreeIndexReader(
                    fileReader,
                    file,
                    candidates.get(file),
                    cacheManager,
                    totalRowCount,
                    rowIdFilter);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to open R-tree index " + file.filePath(), e);
        }
    }

    private CompletableFuture<Optional<GlobalIndexResult>> visitSelectedFiles(
            List<GlobalIndexIOMeta> selected,
            Function<RTreeIndexReader, Optional<GlobalIndexResult>> visitor) {
        if (closed) {
            return completedExceptionally(new IllegalStateException("R-tree reader is closed."));
        }
        if (selected.isEmpty()) {
            return CompletableFuture.completedFuture(Optional.of(GlobalIndexResult.createEmpty()));
        }

        List<CompletableFuture<Optional<GlobalIndexResult>>> futures =
                new ArrayList<>(selected.size());
        for (GlobalIndexIOMeta meta : selected) {
            futures.add(CompletableFuture.supplyAsync(() -> visitFile(meta, visitor), executor));
        }
        // Publish the result outside the read worker so callbacks can issue another read.
        return CompletableFuture.allOf(futures.toArray(new CompletableFuture[0]))
                .thenApply(
                        ignored -> {
                            RoaringNavigableMap64 result = new RoaringNavigableMap64();
                            for (CompletableFuture<Optional<GlobalIndexResult>> future : futures) {
                                Optional<GlobalIndexResult> current = future.join();
                                if (current.isPresent()) {
                                    result.or(current.get().results());
                                }
                            }
                            return Optional.of(GlobalIndexResult.create(result));
                        })
                .whenCompleteAsync((ignored, error) -> {}, COMPLETIONS);
    }

    private Optional<GlobalIndexResult> visitFile(
            GlobalIndexIOMeta file,
            Function<RTreeIndexReader, Optional<GlobalIndexResult>> visitor) {
        Lock readLock = lifecycleLock.readLock();
        readLock.lock();
        try {
            checkState(!closed, "R-tree reader is closed.");
            return visitor.apply(
                    readerCache.computeIfAbsent(file.filePath(), ignored -> openReader(file)));
        } finally {
            readLock.unlock();
        }
    }

    @Override
    public void close() throws IOException {
        // Reject queued work while waiting for the readers already in use.
        closed = true;
        Lock writeLock = lifecycleLock.writeLock();
        writeLock.lock();
        try {
            IOUtils.closeAll(readerCache.values());
        } catch (IOException | RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new IOException(e);
        } finally {
            readerCache.clear();
            writeLock.unlock();
        }
    }

    private static CompletableFuture<Optional<GlobalIndexResult>> unsupported() {
        return CompletableFuture.completedFuture(Optional.empty());
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitStartsWith(
            FieldRef fieldRef, Object literal) {
        return unsupported();
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitEndsWith(
            FieldRef fieldRef, Object literal) {
        return unsupported();
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitContains(
            FieldRef fieldRef, Object literal) {
        return unsupported();
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitLike(
            FieldRef fieldRef, Object literal) {
        return unsupported();
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitLessThan(
            FieldRef fieldRef, Object literal) {
        return unsupported();
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitGreaterOrEqual(
            FieldRef fieldRef, Object literal) {
        return unsupported();
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitNotEqual(
            FieldRef fieldRef, Object literal) {
        return unsupported();
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitLessOrEqual(
            FieldRef fieldRef, Object literal) {
        return unsupported();
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitEqual(
            FieldRef fieldRef, Object literal) {
        return unsupported();
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitGreaterThan(
            FieldRef fieldRef, Object literal) {
        return unsupported();
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitIn(
            FieldRef fieldRef, List<Object> literals) {
        return unsupported();
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitNotIn(
            FieldRef fieldRef, List<Object> literals) {
        return unsupported();
    }
}
