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

import org.apache.paimon.fs.LazySeekableInputStream;
import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.globalindex.GlobalIndexCache;
import org.apache.paimon.globalindex.GlobalIndexIOMeta;
import org.apache.paimon.globalindex.GlobalIndexResult;
import org.apache.paimon.globalindex.KeySerializer;
import org.apache.paimon.globalindex.io.GlobalIndexFileReader;
import org.apache.paimon.io.cache.FileReadCache;
import org.apache.paimon.memory.MemorySlice;
import org.apache.paimon.utils.IOUtils;
import org.apache.paimon.utils.LazyField;
import org.apache.paimon.utils.RoaringNavigableMap64;

import javax.annotation.Nullable;

import java.io.Closeable;
import java.io.IOException;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Predicate;

/** Reader for one bitmap global index file. */
class BitmapIndexReader implements BitmapGlobalIndexFormat.SeekableReader, Closeable {

    private final SeekableInputStream input;
    private final KeySerializer keySerializer;
    private final Comparator<Object> comparator;
    private final GlobalIndexCache cache;
    private final GlobalIndexIOMeta meta;
    private final BitmapGlobalIndexFormat.Footer footer;
    private final LazyField<List<BitmapGlobalIndexFormat.DictionaryBlockMeta>> dictionaryBlocks;

    BitmapIndexReader(
            KeySerializer keySerializer,
            GlobalIndexFileReader fileReader,
            GlobalIndexIOMeta meta,
            @Nullable GlobalIndexCache cache)
            throws IOException {
        this.keySerializer = keySerializer;
        this.comparator = keySerializer.createComparator();
        this.cache = cache == null ? new GlobalIndexCache(0, 0) : cache;
        this.meta = meta;
        this.input = new LazySeekableInputStream(() -> fileReader.getInputStream(meta));
        try {
            this.footer =
                    this.cache
                            .metadata()
                            .getOrLoad(
                                    new FileReadCache.Key<>(
                                            meta.filePath(),
                                            meta.fileSize(),
                                            BitmapGlobalIndexFormat.Footer.class),
                                    () -> BitmapGlobalIndexFormat.readFooter(this, meta.fileSize()),
                                    ignored -> 128L);
            this.dictionaryBlocks = new LazyField<>(this::readDictionaryIndex);
        } catch (IOException | RuntimeException e) {
            IOUtils.closeQuietly(input);
            throw e;
        }
    }

    Optional<GlobalIndexResult> visitIsNotNull() {
        return createResult(isNotNull());
    }

    Optional<GlobalIndexResult> visitIsNull() {
        return createResult(isNull());
    }

    Optional<GlobalIndexResult> visitStartsWith(Object literal) {
        return createResult(startsWith(literal));
    }

    Optional<GlobalIndexResult> visitEndsWith(Object literal) {
        return createResult(endsWith(literal));
    }

    Optional<GlobalIndexResult> visitContains(Object literal) {
        return createResult(contains(literal));
    }

    Optional<GlobalIndexResult> visitLessThan(Object literal) {
        return createResult(lessThan(literal));
    }

    Optional<GlobalIndexResult> visitGreaterOrEqual(Object literal) {
        return createResult(greaterOrEqual(literal));
    }

    Optional<GlobalIndexResult> visitNotEqual(Object literal) {
        return createResult(notEqual(literal));
    }

    Optional<GlobalIndexResult> visitLessOrEqual(Object literal) {
        return createResult(lessOrEqual(literal));
    }

    Optional<GlobalIndexResult> visitEqual(Object literal) {
        return createResult(equal(literal));
    }

    Optional<GlobalIndexResult> visitGreaterThan(Object literal) {
        return createResult(greaterThan(literal));
    }

    Optional<GlobalIndexResult> visitIn(List<Object> literals) {
        return createResult(in(literals));
    }

    // A file with only spanning keys contributes to their unions but has no local intersection.
    Optional<RoaringNavigableMap64> visitAllKeys(
            List<Object> sortedKeys, Map<Object, RoaringNavigableMap64> spanningKeys) {
        return Optional.ofNullable(queryKeys(sortedKeys, true, spanningKeys));
    }

    Optional<GlobalIndexResult> visitNotIn(List<Object> literals) {
        return createResult(notIn(literals));
    }

    Optional<GlobalIndexResult> visitBetween(Object from, Object to) {
        return visitRange(from, to, true, true);
    }

    Optional<GlobalIndexResult> visitRange(
            Object from, Object to, boolean fromInclusive, boolean toInclusive) {
        return createResult(rangeQuery(from, to, fromInclusive, toInclusive));
    }

    RoaringNavigableMap64 like(Predicate<Object> keyPredicate) {
        return scanDictionary(keyPredicate, null, null, false);
    }

    RoaringNavigableMap64 lessThan(Object literal) {
        if (literal == null) {
            return new RoaringNavigableMap64();
        }
        return scanDictionary(key -> comparator.compare(key, literal) < 0, null, literal, true);
    }

    RoaringNavigableMap64 greaterThan(Object literal) {
        if (literal == null) {
            return new RoaringNavigableMap64();
        }
        return scanDictionary(key -> comparator.compare(key, literal) > 0, literal, null, true);
    }

    @Override
    public synchronized byte[] read(long offset, int length) throws IOException {
        input.seek(offset);
        byte[] bytes = new byte[length];
        IOUtils.readFully(input, bytes);
        return bytes;
    }

    @Override
    public void close() throws IOException {
        input.close();
    }

    private static Optional<GlobalIndexResult> createResult(RoaringNavigableMap64 bitmap) {
        return Optional.of(GlobalIndexResult.create(bitmap));
    }

    private RoaringNavigableMap64 isNull() {
        return copy(readBitmap(footer.nullRowsBlock));
    }

    private RoaringNavigableMap64 isNotNull() {
        return copy(readBitmap(footer.nonNullRowsBlock));
    }

    private RoaringNavigableMap64 equal(Object literal) {
        if (literal == null) {
            return new RoaringNavigableMap64();
        }
        List<BitmapGlobalIndexFormat.DictionaryBlockMeta> blocks = dictionaryBlocks.get();
        int index = findLogicalDictionaryBlockIndex(blocks, literal);
        BitmapGlobalIndexFormat.BlockInfo posting =
                index < 0 ? null : findBitmapBlock(dictionaryBlock(blocks.get(index)), literal);
        // Results are mutable. The cache owns the original bitmap.
        return posting == null ? new RoaringNavigableMap64() : copy(readBitmap(posting));
    }

    private RoaringNavigableMap64 in(List<Object> literals) {
        Set<Object> keys = new TreeSet<>(comparator);
        for (Object literal : literals) {
            if (literal != null) {
                keys.add(literal);
            }
        }

        RoaringNavigableMap64 result = queryKeys(keys, false, Collections.emptyMap());
        return result == null ? new RoaringNavigableMap64() : result;
    }

    // Logical order keeps keys from each dictionary together even for little-endian numbers.
    // Hold just the current block when the content cache is disabled or too small.
    @Nullable
    private RoaringNavigableMap64 queryKeys(
            Iterable<Object> sortedKeys,
            boolean matchAll,
            Map<Object, RoaringNavigableMap64> spanningKeys) {
        RoaringNavigableMap64 result = null;
        List<BitmapGlobalIndexFormat.DictionaryBlockMeta> blocks = dictionaryBlocks.get();
        BitmapGlobalIndexFormat.DictionaryBlock current = null;
        int currentIndex = -1;
        for (Object key : sortedKeys) {
            int index = findLogicalDictionaryBlockIndex(blocks, key);
            if (index >= 0 && index != currentIndex) {
                current = dictionaryBlock(blocks.get(index));
                currentIndex = index;
            }
            BitmapGlobalIndexFormat.BlockInfo posting =
                    index < 0 ? null : findBitmapBlock(current, key);
            RoaringNavigableMap64 union = spanningKeys.get(key);
            if (union != null) {
                if (posting != null) {
                    RoaringNavigableMap64 bitmap = readBitmap(posting);
                    synchronized (union) {
                        union.or(bitmap);
                    }
                }
                continue;
            }
            if (posting == null) {
                if (matchAll) {
                    return new RoaringNavigableMap64();
                }
                continue;
            }
            if (result == null) {
                result = copy(readBitmap(posting));
            } else if (matchAll) {
                result.and(readBitmap(posting));
            } else {
                result.or(readBitmap(posting));
            }
            if (matchAll && result.isEmpty()) {
                break;
            }
        }
        return result;
    }

    private RoaringNavigableMap64 startsWith(Object literal) {
        if (literal == null) {
            return new RoaringNavigableMap64();
        }
        RoaringNavigableMap64 result = new RoaringNavigableMap64();
        BitmapGlobalIndexFormat.SerializedKey prefix =
                BitmapGlobalIndexFormat.SerializedKey.fromObject(keySerializer, literal);
        if (prefix.bytes().length == 0) {
            return isNotNull();
        }
        BitmapGlobalIndexFormat.SerializedKey upperBound = prefixUpperBound(prefix);

        List<BitmapGlobalIndexFormat.DictionaryBlockMeta> blocks = dictionaryBlocks.get();
        int first = firstPossibleDictionaryBlock(blocks, prefix);
        int last =
                upperBound == null
                        ? blocks.size() - 1
                        : findSerializedDictionaryBlockIndex(blocks, upperBound);
        for (int i = first; i <= last; i++) {
            if (upperBound != null && blocks.get(i).firstKey.compareTo(upperBound) >= 0) {
                return result;
            }

            // Only the first and last blocks can contain keys outside [prefix, upperBound).
            List<BitmapGlobalIndexFormat.DictionaryEntry> entries =
                    dictionaryBlock(blocks.get(i)).entries;
            int start = i == first ? lowerBound(entries, prefix) : 0;
            int end =
                    i == last && upperBound != null
                            ? lowerBound(entries, upperBound)
                            : entries.size();
            for (int j = start; j < end; j++) {
                result.or(readBitmap(entries.get(j).bitmapBlock));
            }
        }
        return result;
    }

    private static int lowerBound(
            List<BitmapGlobalIndexFormat.DictionaryEntry> entries,
            BitmapGlobalIndexFormat.SerializedKey key) {
        int low = 0;
        int high = entries.size();
        while (low < high) {
            int mid = (low + high) >>> 1;
            if (entries.get(mid).key.compareTo(key) < 0) {
                low = mid + 1;
            } else {
                high = mid;
            }
        }
        return low;
    }

    private RoaringNavigableMap64 endsWith(Object literal) {
        if (literal == null) {
            return new RoaringNavigableMap64();
        }
        BitmapGlobalIndexFormat.SerializedKey suffix =
                BitmapGlobalIndexFormat.SerializedKey.fromObject(keySerializer, literal);
        if (suffix.bytes().length == 0) {
            return isNotNull();
        }
        return scanSerializedDictionary(key -> endsWith(key, suffix));
    }

    private RoaringNavigableMap64 contains(Object literal) {
        if (literal == null) {
            return new RoaringNavigableMap64();
        }
        BitmapGlobalIndexFormat.SerializedKey infix =
                BitmapGlobalIndexFormat.SerializedKey.fromObject(keySerializer, literal);
        if (infix.bytes().length == 0) {
            return isNotNull();
        }
        return scanSerializedDictionary(key -> contains(key, infix));
    }

    private RoaringNavigableMap64 greaterOrEqual(Object literal) {
        if (literal == null) {
            return new RoaringNavigableMap64();
        }
        return scanDictionary(key -> comparator.compare(key, literal) >= 0, literal, null, true);
    }

    private RoaringNavigableMap64 lessOrEqual(Object literal) {
        if (literal == null) {
            return new RoaringNavigableMap64();
        }
        return scanDictionary(key -> comparator.compare(key, literal) <= 0, null, literal, true);
    }

    private RoaringNavigableMap64 rangeQuery(
            Object from, Object to, boolean fromInclusive, boolean toInclusive) {
        if (from == null || to == null) {
            return new RoaringNavigableMap64();
        }
        int boundsOrder = comparator.compare(from, to);
        if (boundsOrder > 0 || (boundsOrder == 0 && !(fromInclusive && toInclusive))) {
            return new RoaringNavigableMap64();
        }
        return scanDictionary(
                key -> {
                    int lower = comparator.compare(key, from);
                    if (lower < 0 || (lower == 0 && !fromInclusive)) {
                        return false;
                    }
                    int upper = comparator.compare(key, to);
                    return upper < 0 || (toInclusive && upper == 0);
                },
                from,
                to,
                true);
    }

    private RoaringNavigableMap64 notEqual(Object literal) {
        if (literal == null) {
            return new RoaringNavigableMap64();
        }

        RoaringNavigableMap64 result = isNotNull();
        result.andNot(equal(literal));
        return result;
    }

    private RoaringNavigableMap64 notIn(List<Object> literals) {
        for (Object literal : literals) {
            if (literal == null) {
                return new RoaringNavigableMap64();
            }
        }

        RoaringNavigableMap64 result = isNotNull();
        result.andNot(in(literals));
        return result;
    }

    private RoaringNavigableMap64 scanDictionary(
            Predicate<Object> keyPredicate,
            @Nullable Object lower,
            @Nullable Object upper,
            boolean rangeBounds) {
        RoaringNavigableMap64 result = new RoaringNavigableMap64();
        List<BitmapGlobalIndexFormat.DictionaryBlockMeta> blocks = dictionaryBlocks.get();
        int rawLowerBlock = lower == null ? -1 : findLogicalDictionaryBlockIndex(blocks, lower);
        int firstBlock = Math.max(0, rawLowerBlock);
        int upperBlock =
                upper == null ? blocks.size() : findLogicalDictionaryBlockIndex(blocks, upper);
        int endBlock = upper == null ? blocks.size() : upperBlock + 1;
        for (int i = firstBlock; i < endBlock; i++) {
            BitmapGlobalIndexFormat.DictionaryBlock dictionaryBlock =
                    dictionaryBlock(blocks.get(i));
            boolean interior =
                    rangeBounds
                            && (lower == null || i > rawLowerBlock)
                            && (upper == null || i < upperBlock);
            for (BitmapGlobalIndexFormat.DictionaryEntry entry : dictionaryBlock.entries) {
                if (interior) {
                    result.or(readBitmap(entry.bitmapBlock));
                } else {
                    Object key = keySerializer.deserialize(MemorySlice.wrap(entry.key.bytes()));
                    if (keyPredicate.test(key)) {
                        result.or(readBitmap(entry.bitmapBlock));
                    }
                }
            }
        }
        return result;
    }

    private RoaringNavigableMap64 scanSerializedDictionary(
            Predicate<BitmapGlobalIndexFormat.SerializedKey> keyPredicate) {
        RoaringNavigableMap64 result = new RoaringNavigableMap64();
        for (BitmapGlobalIndexFormat.DictionaryBlockMeta blockMeta : dictionaryBlocks.get()) {
            BitmapGlobalIndexFormat.DictionaryBlock dictionaryBlock = dictionaryBlock(blockMeta);
            for (BitmapGlobalIndexFormat.DictionaryEntry entry : dictionaryBlock.entries) {
                if (keyPredicate.test(entry.key)) {
                    result.or(readBitmap(entry.bitmapBlock));
                }
            }
        }
        return result;
    }

    private int firstPossibleDictionaryBlock(
            List<BitmapGlobalIndexFormat.DictionaryBlockMeta> blocks,
            BitmapGlobalIndexFormat.SerializedKey key) {
        int index = findSerializedDictionaryBlockIndex(blocks, key);
        return Math.max(index, 0);
    }

    @Nullable
    private BitmapGlobalIndexFormat.BlockInfo findBitmapBlock(
            BitmapGlobalIndexFormat.DictionaryBlock dictionaryBlock, Object key) {
        List<BitmapGlobalIndexFormat.DictionaryEntry> entries = dictionaryBlock.entries;
        int low = 0;
        int high = entries.size() - 1;
        while (low <= high) {
            int mid = (low + high) >>> 1;
            BitmapGlobalIndexFormat.DictionaryEntry entry = entries.get(mid);
            int compare =
                    comparator.compare(
                            keySerializer.deserialize(MemorySlice.wrap(entry.key.bytes())), key);
            if (compare == 0) {
                return entry.bitmapBlock;
            } else if (compare < 0) {
                low = mid + 1;
            } else {
                high = mid - 1;
            }
        }
        return null;
    }

    private RoaringNavigableMap64 readBitmap(BitmapGlobalIndexFormat.BlockInfo bitmapBlock) {
        try {
            return cache.content()
                    .getOrLoad(
                            key(bitmapBlock, RoaringNavigableMap64.class),
                            () -> BitmapGlobalIndexFormat.readBitmap(this, bitmapBlock),
                            RoaringNavigableMap64::retainedSizeInBytes);
        } catch (IOException e) {
            throw new RuntimeException("Failed to read bitmap global index block.", e);
        }
    }

    private int findSerializedDictionaryBlockIndex(
            List<BitmapGlobalIndexFormat.DictionaryBlockMeta> blocks,
            BitmapGlobalIndexFormat.SerializedKey key) {
        int low = 0;
        int high = blocks.size() - 1;
        while (low <= high) {
            int mid = (low + high) >>> 1;
            int compare = blocks.get(mid).firstKey.compareTo(key);
            if (compare <= 0) {
                low = mid + 1;
            } else {
                high = mid - 1;
            }
        }
        return high;
    }

    private int findLogicalDictionaryBlockIndex(
            List<BitmapGlobalIndexFormat.DictionaryBlockMeta> blocks, Object key) {
        int low = 0;
        int high = blocks.size() - 1;
        while (low <= high) {
            int mid = (low + high) >>> 1;
            Object firstKey =
                    keySerializer.deserialize(MemorySlice.wrap(blocks.get(mid).firstKey.bytes()));
            int compare = comparator.compare(firstKey, key);
            if (compare <= 0) {
                low = mid + 1;
            } else {
                high = mid - 1;
            }
        }
        return high;
    }

    private <T> FileReadCache.Key<T> key(BitmapGlobalIndexFormat.BlockInfo block, Class<T> type) {
        return new FileReadCache.Key<>(
                meta.filePath(), meta.fileSize(), type, block.offset, block.length, 0);
    }

    private List<BitmapGlobalIndexFormat.DictionaryBlockMeta> readDictionaryIndex() {
        try {
            return cache.metadata()
                    .getOrLoad(
                            key(footer.indexBlock, DictionaryIndex.class),
                            () ->
                                    new DictionaryIndex(
                                            BitmapGlobalIndexFormat.readIndexBlock(
                                                    this, footer.indexBlock)),
                            DictionaryIndex::retainedSizeInBytes)
                    .blocks;
        } catch (IOException e) {
            throw new RuntimeException("Failed to read bitmap dictionary block index.", e);
        }
    }

    private static final class DictionaryIndex {
        private final List<BitmapGlobalIndexFormat.DictionaryBlockMeta> blocks;

        private DictionaryIndex(List<BitmapGlobalIndexFormat.DictionaryBlockMeta> blocks) {
            this.blocks = blocks;
        }

        private long retainedSizeInBytes() {
            long size = 48;
            for (BitmapGlobalIndexFormat.DictionaryBlockMeta block : blocks) {
                size += 80L + block.firstKey.bytes().length;
            }
            return size;
        }
    }

    private BitmapGlobalIndexFormat.DictionaryBlock dictionaryBlock(
            BitmapGlobalIndexFormat.DictionaryBlockMeta blockMeta) {
        try {
            return cache.content()
                    .getOrLoad(
                            key(blockMeta, BitmapGlobalIndexFormat.DictionaryBlock.class),
                            () -> BitmapGlobalIndexFormat.readDictionaryBlock(this, blockMeta),
                            BitmapGlobalIndexFormat.DictionaryBlock::retainedSizeInBytes);
        } catch (IOException e) {
            throw new RuntimeException("Failed to read bitmap dictionary block.", e);
        }
    }

    private static boolean endsWith(
            BitmapGlobalIndexFormat.SerializedKey key,
            BitmapGlobalIndexFormat.SerializedKey suffix) {
        byte[] keyBytes = key.bytes();
        byte[] suffixBytes = suffix.bytes();
        if (keyBytes.length < suffixBytes.length) {
            return false;
        }
        int keyOffset = keyBytes.length - suffixBytes.length;
        for (int i = 0; i < suffixBytes.length; i++) {
            if (keyBytes[keyOffset + i] != suffixBytes[i]) {
                return false;
            }
        }
        return true;
    }

    private static boolean contains(
            BitmapGlobalIndexFormat.SerializedKey key,
            BitmapGlobalIndexFormat.SerializedKey infix) {
        byte[] keyBytes = key.bytes();
        byte[] infixBytes = infix.bytes();
        if (keyBytes.length < infixBytes.length) {
            return false;
        }
        for (int i = 0; i <= keyBytes.length - infixBytes.length; i++) {
            boolean found = true;
            for (int j = 0; j < infixBytes.length; j++) {
                if (keyBytes[i + j] != infixBytes[j]) {
                    found = false;
                    break;
                }
            }
            if (found) {
                return true;
            }
        }
        return false;
    }

    private static BitmapGlobalIndexFormat.SerializedKey prefixUpperBound(
            BitmapGlobalIndexFormat.SerializedKey prefix) {
        byte[] prefixBytes = prefix.bytes();
        for (int i = prefixBytes.length - 1; i >= 0; i--) {
            int unsignedByte = prefixBytes[i] & 0xFF;
            if (unsignedByte != 0xFF) {
                byte[] upperBound = new byte[i + 1];
                System.arraycopy(prefixBytes, 0, upperBound, 0, i + 1);
                upperBound[i] = (byte) (unsignedByte + 1);
                return new BitmapGlobalIndexFormat.SerializedKey(upperBound);
            }
        }
        return null;
    }

    private static RoaringNavigableMap64 copy(RoaringNavigableMap64 bitmap) {
        return RoaringNavigableMap64.or(new RoaringNavigableMap64(), bitmap);
    }
}
