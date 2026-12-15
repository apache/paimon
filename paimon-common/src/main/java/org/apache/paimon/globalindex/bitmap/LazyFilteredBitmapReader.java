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

package org.apache.paimon.globalindex.bitmap;

import org.apache.paimon.globalindex.ContainsRefiningGlobalIndexReader;
import org.apache.paimon.globalindex.GlobalIndexCache;
import org.apache.paimon.globalindex.GlobalIndexIOMeta;
import org.apache.paimon.globalindex.GlobalIndexReader;
import org.apache.paimon.globalindex.GlobalIndexResult;
import org.apache.paimon.globalindex.KeySerializer;
import org.apache.paimon.globalindex.OffsetGlobalIndexReader;
import org.apache.paimon.globalindex.SortedFileGlobalIndexReader;
import org.apache.paimon.globalindex.UnionGlobalIndexReader;
import org.apache.paimon.globalindex.io.GlobalIndexFileReader;
import org.apache.paimon.predicate.Contains;
import org.apache.paimon.predicate.FieldRef;
import org.apache.paimon.types.DataType;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.RoaringNavigableMap64;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.function.Function;

/** Reader for bitmap global index files. */
public class LazyFilteredBitmapReader extends SortedFileGlobalIndexReader<BitmapIndexReader>
        implements ContainsRefiningGlobalIndexReader {

    private final GlobalIndexFileReader fileReader;
    private final KeySerializer keySerializer;
    @Nullable private final List<Range> coverage;
    @Nullable private final GlobalIndexReader overlappingComplements;
    @Nullable private final GlobalIndexCache cache;

    LazyFilteredBitmapReader(
            GlobalIndexFileReader fileReader,
            List<GlobalIndexIOMeta> files,
            KeySerializer keySerializer,
            long fallbackScanMaxSize,
            long totalRowCount,
            ExecutorService executor,
            @Nullable GlobalIndexCache sharedCache) {
        super(files, keySerializer, fallbackScanMaxSize, totalRowCount, executor);
        this.fileReader = fileReader;
        this.keySerializer = keySerializer;
        this.cache = sharedCache;
        this.coverage = null;
        this.overlappingComplements = null;
    }

    LazyFilteredBitmapReader(
            GlobalIndexFileReader fileReader,
            Map<Range, List<GlobalIndexIOMeta>> shards,
            KeySerializer keySerializer,
            long fallbackScanMaxSize,
            ExecutorService executor,
            @Nullable GlobalIndexCache sharedCache) {
        super(shardedFiles(shards), keySerializer, fallbackScanMaxSize, 0, executor);
        this.fileReader = fileReader;
        this.keySerializer = keySerializer;
        this.cache = sharedCache;
        List<Range> ranges = new ArrayList<>(shards.keySet());
        List<Range> disjointRanges = Range.sortAndMergeOverlap(ranges);
        this.coverage = Range.mergeSortedAsPossible(disjointRanges);

        // A union of per-shard complements differs from a global complement when ranges overlap.
        if (disjointRanges.size() < ranges.size()) {
            List<GlobalIndexReader> readers = new ArrayList<>();
            shards.forEach(
                    (range, files) ->
                            readers.add(
                                    new OffsetGlobalIndexReader(
                                            new LazyFilteredBitmapReader(
                                                    fileReader,
                                                    files,
                                                    keySerializer,
                                                    fallbackScanMaxSize,
                                                    range.count(),
                                                    executor,
                                                    sharedCache),
                                            range.from,
                                            range.to)));
            this.overlappingComplements = new UnionGlobalIndexReader(readers);
        } else {
            this.overlappingComplements = null;
        }
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitIsNotNull(FieldRef fieldRef) {
        return overlappingComplements == null
                ? super.visitIsNotNull(fieldRef)
                : overlappingComplements.visitIsNotNull(fieldRef);
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitNotEqual(
            FieldRef fieldRef, Object literal) {
        return overlappingComplements == null
                ? super.visitNotEqual(fieldRef, literal)
                : overlappingComplements.visitNotEqual(fieldRef, literal);
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitNotIn(
            FieldRef fieldRef, List<Object> literals) {
        return overlappingComplements == null
                ? super.visitNotIn(fieldRef, literals)
                : overlappingComplements.visitNotIn(fieldRef, literals);
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitContainsCandidates(
            FieldRef fieldRef, List<Object> literals, @Nullable GlobalIndexResult candidates) {
        // Bitmap dictionaries produce exact matches, so scan them only in the exact phase.
        return CompletableFuture.completedFuture(Optional.empty());
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitContainsConjunction(
            FieldRef fieldRef, List<Object> literals, @Nullable GlobalIndexResult candidates) {
        if (candidates != null && candidates.results().isEmpty()) {
            return CompletableFuture.completedFuture(Optional.of(GlobalIndexResult.createEmpty()));
        }
        DataType type = fieldRef.type();
        return visitSelectedFiles(
                        selectContainsFiles(
                                fieldRef, literals, file -> intersectsCandidates(file, candidates)),
                        reader -> createResult(reader.like(key -> matchesAll(type, key, literals))))
                .thenApply(result -> candidates == null ? result : result.map(candidates::and));
    }

    private static boolean matchesAll(DataType type, Object key, List<Object> literals) {
        for (Object literal : literals) {
            if (!Contains.INSTANCE.test(type, key, literal)) {
                return false;
            }
        }
        return true;
    }

    private boolean intersectsCandidates(
            GlobalIndexIOMeta file, @Nullable GlobalIndexResult candidates) {
        if (!(file instanceof ShardFile) || candidates == null) {
            return true;
        }
        Range range = ((ShardFile) file).range;
        return candidates.results().contains(range.to)
                || candidates.results().intersects(range.from, range.to);
    }

    @Override
    protected RoaringNavigableMap64 coveredRows() {
        return coverage == null
                ? super.coveredRows()
                : GlobalIndexResult.fromRanges(coverage).results();
    }

    @Override
    protected Optional<GlobalIndexResult> unionResults(
            List<GlobalIndexIOMeta> selected,
            List<CompletableFuture<Optional<GlobalIndexResult>>> futures) {
        if (coverage == null) {
            return super.unionResults(selected, futures);
        }
        RoaringNavigableMap64 merged = new RoaringNavigableMap64();
        for (int i = 0; i < futures.size(); i++) {
            Optional<GlobalIndexResult> current = futures.get(i).join();
            if (!current.isPresent()) {
                return Optional.empty();
            }
            long offset = ((ShardFile) selected.get(i)).range.from;
            merged.orWithOffset(current.get().results(), offset);
        }
        return Optional.of(GlobalIndexResult.create(merged));
    }

    @Override
    public void close() throws IOException {
        try (GlobalIndexReader complements = overlappingComplements) {
            super.close();
        }
    }

    private static List<GlobalIndexIOMeta> shardedFiles(
            Map<Range, List<GlobalIndexIOMeta>> shards) {
        List<GlobalIndexIOMeta> files = new ArrayList<>();
        shards.forEach(
                (range, shardFiles) ->
                        shardFiles.forEach(file -> files.add(new ShardFile(file, range))));
        return files;
    }

    private static final class ShardFile extends GlobalIndexIOMeta {
        private final GlobalIndexIOMeta original;
        private final Range range;

        private ShardFile(GlobalIndexIOMeta original, Range range) {
            super(
                    original.filePath(),
                    original.fileSize(),
                    original.rowCount(),
                    original.metadata());
            this.original = original;
            this.range = range;
        }

        @Override
        public boolean equals(Object other) {
            return super.equals(other) && range.equals(((ShardFile) other).range);
        }

        @Override
        public int hashCode() {
            return 31 * super.hashCode() + range.hashCode();
        }
    }

    CompletableFuture<Optional<GlobalIndexResult>> visitAllKeys(
            FieldRef field, List<Object> literals) {
        Set<Object> keys = new TreeSet<>(keySerializer.createComparator());
        keys.addAll(literals);
        Map<GlobalIndexIOMeta, List<Object>> byFile = new LinkedHashMap<>();
        Map<Object, RoaringNavigableMap64> spanningKeys =
                new TreeMap<>(keySerializer.createComparator());
        for (Object key : keys) {
            Optional<List<GlobalIndexIOMeta>> selected = selectEqualFiles(field, key);
            if (!selected.isPresent()) {
                return CompletableFuture.completedFuture(Optional.empty());
            }
            if (selected.get().isEmpty()) {
                return CompletableFuture.completedFuture(
                        Optional.of(GlobalIndexResult.createEmpty()));
            }
            if (selected.get().size() > 1) {
                spanningKeys.put(key, new RoaringNavigableMap64());
            }
            for (GlobalIndexIOMeta file : selected.get()) {
                byFile.computeIfAbsent(file, ignored -> new ArrayList<>()).add(key);
            }
        }

        // Scan each file once. Intersect file-local keys immediately, but wait for every file
        // to contribute to a spanning key's union before intersecting it.
        List<CompletableFuture<Optional<RoaringNavigableMap64>>> results = new ArrayList<>();
        for (Map.Entry<GlobalIndexIOMeta, List<Object>> entry : byFile.entrySet()) {
            List<Object> fileKeys = entry.getValue();
            results.add(visitFile(entry.getKey(), r -> r.visitAllKeys(fileKeys, spanningKeys)));
        }
        return CompletableFuture.allOf(results.toArray(new CompletableFuture[0]))
                .thenApply(
                        ignored -> {
                            List<RoaringNavigableMap64> matches =
                                    new ArrayList<>(spanningKeys.values());
                            results.forEach(future -> future.join().ifPresent(matches::add));
                            RoaringNavigableMap64 result = matches.get(0);
                            for (int i = 1; i < matches.size() && !result.isEmpty(); i++) {
                                result.and(matches.get(i));
                            }
                            return Optional.of(GlobalIndexResult.create(result));
                        });
    }

    @Override
    protected Optional<GlobalIndexResult> visitIsNull(BitmapIndexReader reader) {
        return reader.visitIsNull();
    }

    @Override
    protected Optional<GlobalIndexResult> visitStartsWith(
            BitmapIndexReader reader, Object literal) {
        return reader.visitStartsWith(literal);
    }

    @Override
    protected Optional<GlobalIndexResult> visitEndsWith(BitmapIndexReader reader, Object literal) {
        return reader.visitEndsWith(literal);
    }

    @Override
    protected Optional<GlobalIndexResult> visitContains(BitmapIndexReader reader, Object literal) {
        return reader.visitContains(literal);
    }

    @Override
    protected Optional<GlobalIndexResult> visitLessThan(BitmapIndexReader reader, Object literal) {
        return reader.visitLessThan(literal);
    }

    @Override
    protected Optional<GlobalIndexResult> visitGreaterOrEqual(
            BitmapIndexReader reader, Object literal) {
        return reader.visitGreaterOrEqual(literal);
    }

    @Override
    protected Optional<GlobalIndexResult> visitLessOrEqual(
            BitmapIndexReader reader, Object literal) {
        return reader.visitLessOrEqual(literal);
    }

    @Override
    protected Optional<GlobalIndexResult> visitEqual(BitmapIndexReader reader, Object literal) {
        return reader.visitEqual(literal);
    }

    @Override
    protected Optional<GlobalIndexResult> visitGreaterThan(
            BitmapIndexReader reader, Object literal) {
        return reader.visitGreaterThan(literal);
    }

    @Override
    protected Optional<GlobalIndexResult> visitIn(BitmapIndexReader reader, List<Object> literals) {
        return reader.visitIn(literals);
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitRange(
            FieldRef fieldRef, Object from, Object to, boolean fromInclusive, boolean toInclusive) {
        return visitRange(
                from,
                to,
                fromInclusive,
                toInclusive,
                reader -> reader.visitRange(from, to, fromInclusive, toInclusive));
    }

    @Override
    protected Optional<GlobalIndexResult> visitBetween(
            BitmapIndexReader reader, Object from, Object to) {
        return reader.visitBetween(from, to);
    }

    @Override
    protected RoaringNavigableMap64 like(
            BitmapIndexReader reader, Function<Object, Boolean> keyPredicate) {
        return reader.like(keyPredicate::apply);
    }

    @Override
    protected RoaringNavigableMap64 lessThan(BitmapIndexReader reader, Object literal) {
        return reader.lessThan(literal);
    }

    @Override
    protected RoaringNavigableMap64 greaterThan(BitmapIndexReader reader, Object literal) {
        return reader.greaterThan(literal);
    }

    @Override
    protected BitmapIndexReader openReader(GlobalIndexIOMeta meta) {
        try {
            GlobalIndexIOMeta file = meta instanceof ShardFile ? ((ShardFile) meta).original : meta;
            return new BitmapIndexReader(keySerializer, fileReader, file, cache);
        } catch (IOException e) {
            throw new RuntimeException(
                    "Can't create bitmap index reader for " + meta.filePath(), e);
        }
    }
}
