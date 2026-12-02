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
import org.apache.paimon.io.cache.CacheManager;
import org.apache.paimon.predicate.FieldRef;
import org.apache.paimon.types.DataField;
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
import java.util.concurrent.ExecutorService;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.stream.Collectors;

import static org.apache.paimon.utils.FutureUtils.completedExceptionally;

/** Prunes spatial files by metadata and delegates lookups to lazy physical readers. */
final class LazyFilteredRTreeReader implements GlobalIndexReader {

    private final DataField field;
    private final GlobalIndexFileReader fileReader;
    private final CacheManager cacheManager;
    private final long totalRowCount;
    private final ExecutorService executor;
    private final Map<Path, RTreeIndexReader> readerCache = new ConcurrentHashMap<>();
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
            CacheManager cacheManager) {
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
        if (!fieldRef.type().equals(field.type())) {
            return unsupported();
        }
        BoundingBox query = BoundingBox.of(minX, minY, maxX, maxY);
        return visitSelectedFiles(
                selectFiles(meta -> meta.items > 0 && query.intersects(meta.bounds)),
                reader -> reader.visitBBoxIntersects(query));
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitIsNull(FieldRef fieldRef) {
        return visitSelectedFiles(
                selectFiles(meta -> meta.nulls > 0), RTreeIndexReader::visitIsNull);
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitIsNotNull(FieldRef fieldRef) {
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
            futures.add(
                    CompletableFuture.supplyAsync(
                            () ->
                                    visitor.apply(
                                            readerCache.computeIfAbsent(
                                                    meta.filePath(), ignored -> openReader(meta))),
                            executor));
        }
        return CompletableFuture.allOf(futures.toArray(new CompletableFuture[0]))
                .thenApply(
                        ignored -> {
                            GlobalIndexResult result = GlobalIndexResult.createEmpty();
                            for (CompletableFuture<Optional<GlobalIndexResult>> future : futures) {
                                Optional<GlobalIndexResult> current = future.join();
                                if (current.isPresent()) {
                                    result = result.or(current.get());
                                }
                            }
                            return Optional.of(result);
                        });
    }

    @Override
    public void close() throws IOException {
        closed = true;
        IOException failure = null;
        for (RTreeIndexReader reader : readerCache.values()) {
            try {
                reader.close();
            } catch (IOException e) {
                if (failure == null) {
                    failure = e;
                } else {
                    failure.addSuppressed(e);
                }
            }
        }
        readerCache.clear();
        if (failure != null) {
            throw failure;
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
