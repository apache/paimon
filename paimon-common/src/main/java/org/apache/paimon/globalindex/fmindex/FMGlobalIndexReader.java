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

package org.apache.paimon.globalindex.fmindex;

import org.apache.paimon.data.BinaryString;
import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.fs.cache.CachingSeekableInputStream;
import org.apache.paimon.globalindex.ContainsRefiningGlobalIndexReader;
import org.apache.paimon.globalindex.GlobalIndexIOMeta;
import org.apache.paimon.globalindex.GlobalIndexResult;
import org.apache.paimon.globalindex.io.GlobalIndexFileReader;
import org.apache.paimon.predicate.FieldRef;
import org.apache.paimon.utils.Preconditions;
import org.apache.paimon.utils.RoaringNavigableMap64;

import org.apache.paimon.shade.guava30.com.google.common.hash.HashCode;
import org.apache.paimon.shade.guava30.com.google.common.hash.Hashing;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutorService;
import java.util.function.Function;

/** Exact FM-index reader using blocked wavelet ranks and value-sampled suffix locations. */
final class FMGlobalIndexReader implements ContainsRefiningGlobalIndexReader {

    @Nullable private final GlobalIndexFileReader fileReader;
    @Nullable private final GlobalIndexIOMeta file;
    private final ExecutorService executor;
    private final FMIndexReadContext readContext;
    @Nullable private final ContainerMetadataLoader containerLoader;
    @Nullable private final FMIndexFile.PartitionMeta partition;
    private final int demandPageSize;
    private final double locateCostRatio;

    // Published with metadata. BlockInfo objects belong to the validated directory, so a
    // block lookup needs neither a new key nor a hash of the file's entire manifest.
    private FMIndexReadContext.DecodedCache blockCache;
    @Nullable private volatile Metadata metadata;

    FMGlobalIndexReader(
            GlobalIndexFileReader fileReader,
            GlobalIndexIOMeta file,
            ExecutorService executor,
            FMIndexReadContext readContext,
            ContainerMetadataLoader containerLoader,
            FMIndexFile.PartitionMeta partition,
            int demandPageSize,
            double locateCostRatio) {
        this.fileReader = fileReader;
        this.file = file;
        this.executor = executor;
        this.readContext = readContext;
        this.containerLoader = containerLoader;
        this.partition = partition;
        this.demandPageSize = readContext.effectiveDemandPageSize(demandPageSize);
        this.locateCostRatio = locateCostRatio;
    }

    private FMGlobalIndexReader(
            ExecutorService executor,
            FMIndexReadContext readContext,
            int demandPageSize,
            double locateCostRatio) {
        this.fileReader = null;
        this.file = null;
        this.executor = executor;
        this.readContext = readContext;
        this.containerLoader = null;
        this.partition = null;
        this.demandPageSize = readContext.effectiveDemandPageSize(demandPageSize);
        this.locateCostRatio = locateCostRatio;
    }

    static FMGlobalIndexReader empty(
            ExecutorService executor,
            FMIndexReadContext readContext,
            int demandPageSize,
            double locateCostRatio) {
        return new FMGlobalIndexReader(executor, readContext, demandPageSize, locateCostRatio);
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitContains(
            FieldRef fieldRef, Object literal) {
        byte[] needle = needle(literal);
        if (needle == null || file == null) {
            return exactEmpty();
        }
        return queryAsync(Collections.singletonList(needle), null);
    }

    /** FM has no lossy coarse phase; returning empty avoids enumerating the same interval twice. */
    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitContainsCandidates(
            FieldRef fieldRef, List<Object> literals, @Nullable GlobalIndexResult candidates) {
        Preconditions.checkArgument(!literals.isEmpty(), "Contains candidates must not be empty.");
        return CompletableFuture.completedFuture(Optional.empty());
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitContainsConjunction(
            FieldRef fieldRef, List<Object> literals, @Nullable GlobalIndexResult candidates) {
        Preconditions.checkArgument(!literals.isEmpty(), "Contains conjunction must not be empty.");
        if (file == null || (candidates != null && candidates.results().isEmpty())) {
            return exactEmpty();
        }
        List<byte[]> needles = new ArrayList<>(literals.size());
        for (Object literal : literals) {
            byte[] needle = needle(literal);
            if (needle == null) {
                return exactEmpty();
            }
            needles.add(needle);
        }
        return queryAsync(needles, candidates);
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitIsNull(FieldRef fieldRef) {
        return file == null ? exactEmpty() : nullQueryAsync(true);
    }

    @Override
    public CompletableFuture<Optional<GlobalIndexResult>> visitIsNotNull(FieldRef fieldRef) {
        return file == null ? exactEmpty() : nullQueryAsync(false);
    }

    private CompletableFuture<Optional<GlobalIndexResult>> queryAsync(
            List<byte[]> needles, @Nullable GlobalIndexResult candidates) {
        if (candidatesDisjointFromIndexMeta(candidates)) {
            return exactEmpty();
        }
        return CompletableFuture.supplyAsync(
                () -> readContext.withFileReadPermit(() -> queryUnchecked(needles, candidates)),
                executor);
    }

    private CompletableFuture<Optional<GlobalIndexResult>> nullQueryAsync(boolean nulls) {
        return CompletableFuture.supplyAsync(
                () -> readContext.withFileReadPermit(() -> queryNullsUnchecked(nulls)), executor);
    }

    private Optional<GlobalIndexResult> queryUnchecked(
            List<byte[]> needles, @Nullable GlobalIndexResult candidates) {
        if (candidatesDisjointFromIndexMeta(candidates)) {
            return exactEmptyResult();
        }
        try (SeekableInputStream input = inputStream()) {
            Metadata current = metadata(input);
            if (candidates != null
                    && !candidates
                            .results()
                            .intersects(
                                    current.footer.firstRowId,
                                    current.footer.firstRowId + current.footer.rowCount)) {
                return exactEmptyResult();
            }
            boolean hasNonEmptyNeedle = false;
            for (byte[] needle : needles) {
                if (needle.length > 0) {
                    hasNonEmptyNeedle = true;
                    break;
                }
            }
            if (hasNonEmptyNeedle && !readContext.supportsLocate()) {
                return Optional.empty();
            }
            // Like Milvus, decline index evaluation when occurrence-level SA location is too
            // expensive. The caller can then scan the source values without duplicating them here.
            List<SearchInterval> intervals = new ArrayList<>(needles.size());
            for (byte[] needle : needles) {
                if (needle.length > 0) {
                    SearchInterval interval = backwardSearch(input, current.directory, needle);
                    if (interval.isEmpty()) {
                        return exactEmptyResult();
                    }
                    intervals.add(interval);
                }
            }
            intervals.sort((left, right) -> Integer.compare(left.size(), right.size()));

            RoaringNavigableMap64 result = null;
            for (SearchInterval interval : intervals) {
                if (!shouldLocate(current, interval)) {
                    return Optional.empty();
                }
                RoaringNavigableMap64 matches = locateRows(input, current, interval);
                if (result == null) {
                    result = matches;
                    if (candidates != null) {
                        result.and(candidates.results());
                    }
                } else {
                    result.and(matches);
                }
                if (result.isEmpty()) {
                    return exactEmptyResult();
                }
            }
            if (result == null) {
                result = nullRows(input, current, false);
                if (candidates != null) {
                    result.and(candidates.results());
                }
            }
            return Optional.of(GlobalIndexResult.create(result));
        } catch (IOException e) {
            throw new CompletionException("Failed to read FM global index.", e);
        }
    }

    private boolean candidatesDisjointFromIndexMeta(@Nullable GlobalIndexResult candidates) {
        return candidates != null
                && partition != null
                && !candidates
                        .results()
                        .intersects(
                                partition.firstRowId, partition.firstRowId + partition.rowCount);
    }

    private Optional<GlobalIndexResult> queryNullsUnchecked(boolean nulls) {
        try (SeekableInputStream input = inputStream()) {
            Metadata current = metadata(input);
            return Optional.of(GlobalIndexResult.create(nullRows(input, current, nulls)));
        } catch (IOException e) {
            throw new CompletionException("Failed to read FM global index.", e);
        }
    }

    private SearchInterval backwardSearch(
            SeekableInputStream input, FMIndexFile.Directory directory, byte[] needle)
            throws IOException {
        int lower = 0;
        int upper = directory.textLength;
        for (int i = needle.length - 1; i >= 0 && lower < upper; i--) {
            int symbol = directory.byteToSymbol[needle[i] & 0xFF];
            if (symbol < 0) {
                return new SearchInterval(0, 0);
            }
            int cumulative = directory.cumulativeCounts[symbol];
            RankPair ranks = rankPair(input, directory, symbol, lower, upper);
            lower = cumulative + ranks.lower;
            upper = cumulative + ranks.upper;
        }
        return new SearchInterval(lower, upper);
    }

    private boolean shouldLocate(Metadata metadata, SearchInterval interval) {
        if (!readContext.supportsLocate()) {
            return false;
        }
        FMIndexFile.Directory directory = metadata.directory;
        double locateCost = (double) interval.size() * directory.sampleRate;
        long textBytes = (long) directory.textLength - directory.rowCount - 1;
        return locateCost < locateCostRatio * textBytes;
    }

    private RoaringNavigableMap64 locateRows(
            SeekableInputStream input, Metadata metadata, SearchInterval interval)
            throws IOException {
        RoaringNavigableMap64 result = new RoaringNavigableMap64();
        for (int bwtRow = interval.lower; bwtRow < interval.upper; bwtRow++) {
            int textPosition = locate(input, metadata.directory, bwtRow);
            Preconditions.checkState(
                    textPosition >= 0 && textPosition < metadata.directory.textLength - 1,
                    "FM index located an invalid text position.");
            int rowOrdinal = rankOnes(input, metadata.directory.rowBoundaries, textPosition);
            Preconditions.checkState(
                    rowOrdinal >= 0 && rowOrdinal < metadata.directory.rowCount,
                    "FM index located an invalid row ordinal: bwtRow=%s, textPosition=%s, rowOrdinal=%s, rowCount=%s.",
                    bwtRow,
                    textPosition,
                    rowOrdinal,
                    metadata.directory.rowCount);
            result.add(metadata.footer.firstRowId + rowOrdinal);
        }
        return result;
    }

    private int locate(SeekableInputStream input, FMIndexFile.Directory directory, int bwtRow)
            throws IOException {
        int current = bwtRow;
        int steps = 0;
        while (!bit(input, directory.sampledRows, current)) {
            current = lf(input, directory, current);
            steps++;
            Preconditions.checkState(
                    steps < directory.sampleRate,
                    "FM index SA locate exceeded its value-sampling bound.");
        }
        int sampleOrdinal = rankOnes(input, directory.sampledRows, current);
        int sample = sampleValue(input, directory.sampleValues, sampleOrdinal);
        Preconditions.checkState(
                sample >= 0 && sample < directory.textLength && sample % directory.sampleRate == 0,
                "Invalid FM index sampled suffix value.");
        return (int) (((long) sample + steps) % directory.textLength);
    }

    private int lf(SeekableInputStream input, FMIndexFile.Directory directory, int position)
            throws IOException {
        int current = position;
        int symbol = 0;
        for (int level = 0; level < directory.levelCount; level++) {
            FMIndexFile.QuadBlockMeta meta = directory.wavelets[level].block(current);
            FMIndexFile.QuadBlock block = quadBlock(input, directory.wavelets[level], meta);
            int local = current - meta.firstValue;
            int digit = block.get(local);
            symbol = (symbol << 2) | digit;
            current =
                    directory.digitStarts[level][digit]
                            + meta.prefixCounts[digit]
                            + block.rank(digit, local);
        }
        Preconditions.checkState(
                symbol < directory.alphabetSize
                        && current >= directory.waveletStarts[symbol]
                        && current
                                < directory.waveletStarts[symbol]
                                        + directory.cumulativeCounts[symbol + 1]
                                        - directory.cumulativeCounts[symbol],
                "FM index LF mapping returned an invalid row.");
        return directory.cumulativeCounts[symbol] + current - directory.waveletStarts[symbol];
    }

    private RankPair rankPair(
            SeekableInputStream input,
            FMIndexFile.Directory directory,
            int symbol,
            int lower,
            int upper)
            throws IOException {
        Preconditions.checkArgument(
                lower >= 0 && lower <= upper && upper <= directory.textLength,
                "Invalid FM rank interval.");
        for (int level = 0; level < directory.levelCount; level++) {
            int shift = (directory.levelCount - level - 1) * 2;
            int digit = (symbol >>> shift) & 3;
            int start = directory.digitStarts[level][digit];
            RankPair ranks = rankDigitPair(input, directory.wavelets[level], digit, lower, upper);
            lower = start + ranks.lower;
            upper = start + ranks.upper;
        }
        int symbolStart = directory.waveletStarts[symbol];
        return new RankPair(lower - symbolStart, upper - symbolStart);
    }

    private RankPair rankDigitPair(
            SeekableInputStream input,
            FMIndexFile.QuadVectorMeta vector,
            int digit,
            int lower,
            int upper)
            throws IOException {
        if (lower == upper) {
            int rank = rankDigit(input, vector, digit, lower);
            return new RankPair(rank, rank);
        }
        FMIndexFile.QuadBlockMeta lowerMeta = rankBlock(vector, lower);
        FMIndexFile.QuadBlockMeta upperMeta = rankBlock(vector, upper);
        if (lowerMeta != null && lowerMeta == upperMeta) {
            FMIndexFile.QuadBlock block = quadBlock(input, vector, lowerMeta);
            return new RankPair(
                    lowerMeta.prefixCounts[digit] + block.rank(digit, lower - lowerMeta.firstValue),
                    upperMeta.prefixCounts[digit]
                            + block.rank(digit, upper - upperMeta.firstValue));
        }
        return new RankPair(
                rankDigit(input, vector, digit, lower), rankDigit(input, vector, digit, upper));
    }

    @Nullable
    private static FMIndexFile.QuadBlockMeta rankBlock(FMIndexFile.QuadVectorMeta vector, int end) {
        return end == 0 || end == vector.valueLength || end % FMIndexFile.QUAD_BLOCK_VALUES == 0
                ? null
                : vector.block(end - 1);
    }

    private int rankDigit(
            SeekableInputStream input, FMIndexFile.QuadVectorMeta vector, int digit, int end)
            throws IOException {
        if (end == 0) {
            return 0;
        }
        if (end == vector.valueLength) {
            return vector.totalCounts[digit];
        }
        if (end % FMIndexFile.QUAD_BLOCK_VALUES == 0) {
            return vector.block(end).prefixCounts[digit];
        }
        FMIndexFile.QuadBlockMeta meta = vector.block(end - 1);
        return meta.prefixCounts[digit]
                + quadBlock(input, vector, meta).rank(digit, end - meta.firstValue);
    }

    private FMIndexFile.QuadBlock quadBlock(
            SeekableInputStream input,
            FMIndexFile.QuadVectorMeta vector,
            FMIndexFile.QuadBlockMeta meta)
            throws IOException {
        Preconditions.checkState(file != null, "Missing FM index file.");
        FMIndexFile.QuadBlock block = blockCache.get(meta.block, FMIndexFile.QuadBlock.class);
        if (block != null) {
            return block;
        }
        int blockIndex = meta.firstValue / FMIndexFile.QUAD_BLOCK_VALUES;
        List<FMIndexFile.QuadBlockMeta> demandPage =
                demandPage(vector.blocks, blockIndex, demandPageSize, blockMeta -> blockMeta.block);
        List<FMIndexFile.BlockInfo> blockInfos = new ArrayList<>(demandPage.size());
        for (FMIndexFile.QuadBlockMeta pageBlock : demandPage) {
            blockInfos.add(pageBlock.block);
        }
        List<byte[]> pageBytes = FMIndexFile.readBlocks(input, blockInfos, file.fileSize());
        FMIndexFile.QuadBlock requested = null;
        for (int i = 0; i < demandPage.size(); i++) {
            FMIndexFile.QuadBlockMeta pageMeta = demandPage.get(i);
            FMIndexFile.QuadBlock decoded =
                    blockCache.get(pageMeta.block, FMIndexFile.QuadBlock.class);
            if (decoded == null) {
                decoded = FMIndexFile.decodeQuadBlock(pageBytes.get(i), pageMeta);
                decoded =
                        blockCache.putIfAbsent(
                                pageMeta.block,
                                FMIndexFile.QuadBlock.class,
                                decoded,
                                decoded.retainedSizeInBytes());
            }
            if (pageMeta == meta) {
                requested = decoded;
            }
        }
        Preconditions.checkState(requested != null, "FM demand page missed its requested block.");
        return requested;
    }

    private <T> List<T> demandPage(
            List<T> blocks,
            int requestedBlock,
            int targetBytes,
            Function<T, FMIndexFile.BlockInfo> blockInfo) {
        Preconditions.checkElementIndex(requestedBlock, blocks.size(), "FM wavelet block");
        int start = 0;
        while (start < blocks.size()) {
            int end = start;
            long bytes = 0;
            while (end < blocks.size()) {
                int blockBytes = blockInfo.apply(blocks.get(end)).uncompressedLength;
                if (end > start && bytes + blockBytes > targetBytes) {
                    break;
                }
                bytes += blockBytes;
                end++;
            }
            if (requestedBlock < end) {
                // Keep a single contiguous read. Do not fetch or decompress warm page edges.
                while (start < requestedBlock
                        && blockCache.contains(blockInfo.apply(blocks.get(start)))) {
                    start++;
                }
                while (end > requestedBlock + 1
                        && blockCache.contains(blockInfo.apply(blocks.get(end - 1)))) {
                    end--;
                }
                return blocks.subList(start, end);
            }
            start = end;
        }
        throw new IllegalStateException("FM wavelet block is outside its demand pages.");
    }

    private boolean bit(SeekableInputStream input, FMIndexFile.BitVectorMeta vector, int position)
            throws IOException {
        FMIndexFile.BitBlockMeta meta = vector.block(position);
        return bitBlock(input, vector, meta).get(position - meta.firstBit);
    }

    private int rankOnes(SeekableInputStream input, FMIndexFile.BitVectorMeta vector, int end)
            throws IOException {
        if (end == 0) {
            return 0;
        }
        if (end == vector.bitLength) {
            return vector.totalOnes;
        }
        if (end % FMIndexFile.BLOCK_BITS == 0) {
            return vector.block(end).prefixOnes;
        }
        FMIndexFile.BitBlockMeta meta = vector.block(end - 1);
        return meta.prefixOnes + bitBlock(input, vector, meta).rankOnes(end - meta.firstBit);
    }

    private FMIndexFile.BitBlock bitBlock(
            SeekableInputStream input,
            FMIndexFile.BitVectorMeta vector,
            FMIndexFile.BitBlockMeta meta)
            throws IOException {
        Preconditions.checkState(file != null, "Missing FM index file.");
        FMIndexFile.BitBlock block = blockCache.get(meta.block, FMIndexFile.BitBlock.class);
        if (block != null) {
            return block;
        }
        int blockIndex = meta.firstBit / FMIndexFile.BLOCK_BITS;
        List<FMIndexFile.BitBlockMeta> demandPage =
                demandPage(vector.blocks, blockIndex, demandPageSize, blockMeta -> blockMeta.block);
        List<FMIndexFile.BlockInfo> blockInfos = new ArrayList<>(demandPage.size());
        for (FMIndexFile.BitBlockMeta pageBlock : demandPage) {
            blockInfos.add(pageBlock.block);
        }
        List<byte[]> pageBytes = FMIndexFile.readBlocks(input, blockInfos, file.fileSize());
        FMIndexFile.BitBlock requested = null;
        for (int i = 0; i < demandPage.size(); i++) {
            FMIndexFile.BitBlockMeta pageMeta = demandPage.get(i);
            FMIndexFile.BitBlock decoded =
                    blockCache.get(pageMeta.block, FMIndexFile.BitBlock.class);
            if (decoded == null) {
                decoded = FMIndexFile.decodeBitBlock(pageBytes.get(i), pageMeta);
                decoded =
                        blockCache.putIfAbsent(
                                pageMeta.block,
                                FMIndexFile.BitBlock.class,
                                decoded,
                                decoded.retainedSizeInBytes());
            }
            if (pageMeta == meta) {
                requested = decoded;
            }
        }
        Preconditions.checkState(requested != null, "FM demand page missed its requested block.");
        return requested;
    }

    private int sampleValue(
            SeekableInputStream input, FMIndexFile.IntVectorMeta vector, int position)
            throws IOException {
        Preconditions.checkState(file != null, "Missing FM index file.");
        FMIndexFile.IntBlockMeta meta = vector.block(position);
        int[] values = blockCache.get(meta.block, int[].class);
        if (values == null) {
            int blockIndex = meta.firstValue / FMIndexFile.VALUE_BLOCK_INTS;
            List<FMIndexFile.IntBlockMeta> demandPage =
                    demandPage(
                            vector.blocks,
                            blockIndex,
                            demandPageSize,
                            blockMeta -> blockMeta.block);
            List<FMIndexFile.BlockInfo> blockInfos = new ArrayList<>(demandPage.size());
            for (FMIndexFile.IntBlockMeta pageBlock : demandPage) {
                blockInfos.add(pageBlock.block);
            }
            List<byte[]> pageBytes = FMIndexFile.readBlocks(input, blockInfos, file.fileSize());
            for (int i = 0; i < demandPage.size(); i++) {
                FMIndexFile.IntBlockMeta pageMeta = demandPage.get(i);
                int[] decoded = blockCache.get(pageMeta.block, int[].class);
                if (decoded == null) {
                    decoded = FMIndexFile.decodeIntBlock(pageBytes.get(i), pageMeta);
                    decoded =
                            blockCache.putIfAbsent(
                                    pageMeta.block,
                                    int[].class,
                                    decoded,
                                    decoded.length * Integer.BYTES);
                }
                if (pageMeta == meta) {
                    values = decoded;
                }
            }
            Preconditions.checkState(
                    values != null, "FM demand page missed its requested sample block.");
        }
        return values[position - meta.firstValue];
    }

    private RoaringNavigableMap64 nullRows(
            SeekableInputStream input, Metadata metadata, boolean selectNulls) throws IOException {
        RoaringNavigableMap64 result = new RoaringNavigableMap64();
        FMIndexFile.BitVectorMeta nullRows = metadata.directory.nullRows;
        for (FMIndexFile.BitBlockMeta meta : nullRows.blocks) {
            FMIndexFile.BitBlock block = bitBlock(input, nullRows, meta);
            for (int local = 0; local < meta.bitCount; local++) {
                if (block.get(local) == selectNulls) {
                    result.add(metadata.footer.firstRowId + meta.firstBit + local);
                }
            }
        }
        return result;
    }

    private Metadata metadata(SeekableInputStream input) throws IOException {
        Metadata current = metadata;
        if (current != null) {
            return current;
        }
        synchronized (this) {
            current = metadata;
            if (current == null) {
                Preconditions.checkState(file != null, "Missing FM index file.");
                Preconditions.checkState(
                        containerLoader != null && partition != null,
                        "Missing FM index container metadata.");
                blockCache = readContext.cache(input);
                PartitionKey key = null;
                if (blockCache != readContext.localCache) {
                    key =
                            new PartitionKey(
                                    ((CachingSeekableInputStream) input).cacheKey(),
                                    file.fileSize(),
                                    containerLoader.manifestHash,
                                    partition.startOffset);
                    current = blockCache.get(key, Metadata.class);
                }
                if (current == null) {
                    FMIndexFile.ContainerFooter containerFooter = containerLoader.validate(input);
                    FMIndexFile.Footer footer =
                            FMIndexFile.readFooter(input, partition, file.fileSize());
                    Preconditions.checkState(
                            footer.featureFlags == containerFooter.featureFlags,
                            "FM index partition and container feature flags do not match.");
                    FMIndexFile.Directory directory =
                            FMIndexFile.readDirectory(input, footer, file.fileSize());
                    current = new Metadata(footer, directory);
                    if (key != null) {
                        current =
                                blockCache.putIfAbsent(
                                        key,
                                        Metadata.class,
                                        current,
                                        key.retainedBytes() + directory.retainedBytes());
                    }
                }
                metadata = current;
            }
        }
        return current;
    }

    private SeekableInputStream inputStream() throws IOException {
        Preconditions.checkState(fileReader != null && file != null, "Missing FM index file.");
        return fileReader.getInputStream(file);
    }

    @Nullable
    private static byte[] needle(@Nullable Object literal) {
        if (literal == null) {
            return null;
        }
        Preconditions.checkArgument(
                literal instanceof BinaryString,
                "FM contains literal must be BinaryString, but found %s.",
                literal.getClass().getName());
        return ((BinaryString) literal).toBytes();
    }

    private CompletableFuture<Optional<GlobalIndexResult>> exactEmpty() {
        return CompletableFuture.completedFuture(exactEmptyResult());
    }

    private static Optional<GlobalIndexResult> exactEmptyResult() {
        return Optional.of(GlobalIndexResult.createEmpty());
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

    @Override
    public void close() {}

    private static final class SearchInterval {
        private final int lower;
        private final int upper;

        private SearchInterval(int lower, int upper) {
            this.lower = lower;
            this.upper = upper;
        }

        private boolean isEmpty() {
            return lower >= upper;
        }

        private int size() {
            return upper - lower;
        }
    }

    private static final class RankPair {
        private final int lower;
        private final int upper;

        private RankPair(int lower, int upper) {
            this.lower = lower;
            this.upper = upper;
        }
    }

    private static final class PartitionKey {
        private final String cacheKey;
        private final long fileSize;
        private final HashCode manifestHash;
        private final long offset;

        private PartitionKey(String cacheKey, long fileSize, HashCode manifestHash, long offset) {
            this.cacheKey = cacheKey;
            this.fileSize = fileSize;
            this.manifestHash = manifestHash;
            this.offset = offset;
        }

        long retainedBytes() {
            return 192L + 2L * cacheKey.length();
        }

        @Override
        public int hashCode() {
            return Objects.hash(cacheKey, fileSize, manifestHash, offset);
        }

        @Override
        public boolean equals(Object other) {
            if (!(other instanceof PartitionKey)) {
                return false;
            }
            PartitionKey that = (PartitionKey) other;
            return offset == that.offset
                    && fileSize == that.fileSize
                    && cacheKey.equals(that.cacheKey)
                    && manifestHash.equals(that.manifestHash);
        }
    }

    private static final class Metadata {
        private final FMIndexFile.Footer footer;
        private final FMIndexFile.Directory directory;

        private Metadata(FMIndexFile.Footer footer, FMIndexFile.Directory directory) {
            this.footer = footer;
            this.directory = directory;
        }
    }

    static final class ContainerMetadataLoader {
        private final GlobalIndexIOMeta file;
        private final FMIndexFile.IndexMeta expected;
        private final HashCode manifestHash;
        @Nullable private FMIndexFile.ContainerFooter footer;

        ContainerMetadataLoader(GlobalIndexIOMeta file, FMIndexFile.IndexMeta expected) {
            this.file = file;
            this.expected = expected;
            this.manifestHash = Hashing.sha256().hashBytes(file.metadata());
        }

        synchronized FMIndexFile.ContainerFooter validate(SeekableInputStream input)
                throws IOException {
            if (footer != null) {
                return footer;
            }
            FMIndexFile.ContainerFooter current =
                    FMIndexFile.readContainerFooter(input, file.fileSize());
            FMIndexFile.IndexMeta actual =
                    FMIndexFile.readContainerDirectory(input, current, file.fileSize());
            Preconditions.checkState(
                    expected.sameLayout(actual),
                    "FM index manifest metadata does not match the container directory.");
            footer = current;
            return current;
        }
    }

    static final class FileSetRowCountValidator {
        private final long expectedTotalRowCount;
        private final FileRowRange[] ranges;
        private final boolean[] validated;
        private int validatedFiles;
        @Nullable private String failure;

        FileSetRowCountValidator(int fileCount, long expectedTotalRowCount) {
            Preconditions.checkArgument(fileCount > 0, "FM index file count must be positive.");
            Preconditions.checkArgument(
                    expectedTotalRowCount > 0, "FM index total row count must be positive.");
            this.expectedTotalRowCount = expectedTotalRowCount;
            this.ranges = new FileRowRange[fileCount];
            this.validated = new boolean[fileCount];
        }

        synchronized void validate(
                int filePosition, long fileRowCount, long firstRowId, long lastRowId) {
            Preconditions.checkElementIndex(filePosition, ranges.length, "FM index file position");
            if (failure != null) {
                throw new IllegalStateException(failure);
            }
            if (validated[filePosition]) {
                FileRowRange previous = ranges[filePosition];
                Preconditions.checkState(
                        previous.rowCount == fileRowCount
                                && previous.firstRowId == firstRowId
                                && previous.lastRowId == lastRowId,
                        "FM index file row range changed while reading.");
                return;
            }
            if (fileRowCount <= 0
                    || firstRowId < 0
                    || lastRowId < firstRowId
                    || lastRowId >= expectedTotalRowCount) {
                fail(
                        String.format(
                                "FM index file row range [%s, %s] is outside source range [0, %s).",
                                firstRowId, lastRowId, expectedTotalRowCount));
            }
            if (lastRowId - firstRowId != fileRowCount - 1) {
                fail("FM index file row range does not match its row count.");
            }
            validated[filePosition] = true;
            ranges[filePosition] = new FileRowRange(fileRowCount, firstRowId, lastRowId);
            validatedFiles++;
            if (validatedFiles != ranges.length) {
                return;
            }
            long total = 0;
            for (FileRowRange range : ranges) {
                if (total > Long.MAX_VALUE - range.rowCount) {
                    fail("FM index total row count overflow.");
                }
                total += range.rowCount;
            }
            if (total != expectedTotalRowCount) {
                fail(
                        String.format(
                                "FM index row count mismatch: expected=%s, files=%s.",
                                expectedTotalRowCount, total));
            }
            FileRowRange[] ordered = ranges.clone();
            Arrays.sort(ordered, (left, right) -> Long.compare(left.firstRowId, right.firstRowId));
            long expected = 0;
            for (FileRowRange range : ordered) {
                if (range.firstRowId != expected) {
                    fail(
                            String.format(
                                    "FM index file row ranges do not exactly cover source rows: expected row %s, found %s.",
                                    expected, range.firstRowId));
                }
                expected = range.lastRowId + 1;
            }
        }

        private void fail(String message) {
            failure = message;
            throw new IllegalStateException(message);
        }
    }

    private static final class FileRowRange {
        private final long rowCount;
        private final long firstRowId;
        private final long lastRowId;

        private FileRowRange(long rowCount, long firstRowId, long lastRowId) {
            this.rowCount = rowCount;
            this.firstRowId = firstRowId;
            this.lastRowId = lastRowId;
        }
    }
}
