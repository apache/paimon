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

package org.apache.paimon.globalindex.btree;

import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.globalindex.GlobalIndexCache;
import org.apache.paimon.globalindex.GlobalIndexEvaluator;
import org.apache.paimon.globalindex.GlobalIndexIOMeta;
import org.apache.paimon.globalindex.GlobalIndexReader;
import org.apache.paimon.globalindex.GlobalIndexResult;
import org.apache.paimon.globalindex.GlobalIndexSingleColumnWriter;
import org.apache.paimon.globalindex.OffsetGlobalIndexReader;
import org.apache.paimon.globalindex.ResultEntry;
import org.apache.paimon.globalindex.UnionGlobalIndexReader;
import org.apache.paimon.globalindex.btree.BTreeIndexReader.KeyRowIds;
import org.apache.paimon.globalindex.io.GlobalIndexFileReader;
import org.apache.paimon.options.MemorySize;
import org.apache.paimon.options.Options;
import org.apache.paimon.predicate.And;
import org.apache.paimon.predicate.CompoundPredicate;
import org.apache.paimon.predicate.FieldRef;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.predicate.TopN;
import org.apache.paimon.testutils.junit.parameterized.ParameterizedTestExtension;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.IntType;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.Pair;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.SemaphoredDelegatingExecutor;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.TestTemplate;
import org.junit.jupiter.api.extension.ExtendWith;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.apache.paimon.predicate.SortValue.NullOrdering.NULLS_LAST;
import static org.apache.paimon.predicate.SortValue.SortDirection.ASCENDING;
import static org.apache.paimon.predicate.SortValue.SortDirection.DESCENDING;
import static org.apache.paimon.shade.guava30.com.google.common.util.concurrent.MoreExecutors.newDirectExecutorService;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;

/** Test for {@link LazyFilteredBTreeReader} to read multiple files. */
@ExtendWith(ParameterizedTestExtension.class)
public class LazyFilteredBTreeIndexReaderTest extends AbstractIndexReaderTest {

    LazyFilteredBTreeIndexReaderTest(List<Object> args) {
        super(args);
    }

    @Override
    protected GlobalIndexReader prepareDataAndCreateReader() throws Exception {
        List<GlobalIndexIOMeta> written = writeData();
        return globalIndexer.createReader(
                fileReader, written, dataNum, null, newDirectExecutorService());
    }

    private List<GlobalIndexIOMeta> writeData() throws Exception {
        int fileNum = 10;
        List<GlobalIndexIOMeta> written = new ArrayList<>(fileNum);

        int currentStart = 0;
        int recordPerFile = dataNum / fileNum;
        while (currentStart < dataNum) {
            int nextStart = Math.min(currentStart + recordPerFile, dataNum);
            written.add(writeData(data.subList(currentStart, nextStart)));
            currentStart = nextStart;
        }

        return written;
    }

    @TestTemplate
    public void testFusedRangeThroughEvaluatorAndWrappers() throws Exception {
        List<Pair<Object, Long>> values = new ArrayList<>(data);
        values.add(Pair.of(null, (long) dataNum));
        List<GlobalIndexIOMeta> written = Collections.singletonList(writeData(values));
        RowType rowType =
                new RowType(Collections.singletonList(new DataField(1, "testField", dataType)));
        PredicateBuilder builder = new PredicateBuilder(rowType);
        LazyFilteredBTreeReader indexReader =
                spy(
                        (LazyFilteredBTreeReader)
                                globalIndexer.createReader(
                                        fileReader,
                                        written,
                                        dataNum + 1,
                                        null,
                                        newDirectExecutorService()));
        BTreeIndexReader btreeReader = spy(indexReader.openReader(written.get(0)));
        doReturn(btreeReader).when(indexReader).openReader(written.get(0));
        GlobalIndexReader wrapped =
                new UnionGlobalIndexReader(
                        Collections.singletonList(
                                new OffsetGlobalIndexReader(indexReader, 1000L, 1000L + dataNum)));
        try (GlobalIndexEvaluator evaluator =
                new GlobalIndexEvaluator(rowType, fieldId -> Collections.singletonList(wrapped))) {
            Object from = data.get(dataNum / 4).getKey();
            Object to = data.get(dataNum * 3 / 4).getKey();
            // Include empty and singleton intervals, and both predicate orders.
            for (Object[] bounds :
                    Arrays.asList(
                            new Object[] {from, to},
                            new Object[] {from, from},
                            new Object[] {to, from})) {
                for (boolean lowerInclusive : Arrays.asList(false, true)) {
                    for (boolean upperInclusive : Arrays.asList(false, true)) {
                        Predicate lower =
                                lowerInclusive
                                        ? builder.greaterOrEqual(0, bounds[0])
                                        : builder.greaterThan(0, bounds[0]);
                        Predicate upper =
                                upperInclusive
                                        ? builder.lessOrEqual(0, bounds[1])
                                        : builder.lessThan(0, bounds[1]);
                        for (List<Predicate> order :
                                Arrays.asList(
                                        Arrays.asList(lower, upper), Arrays.asList(upper, lower))) {
                            clearInvocations(btreeReader);
                            GlobalIndexEvaluator.Evaluation result =
                                    evaluator
                                            .evaluateWithContributingFields(
                                                    new CompoundPredicate(And.INSTANCE, order))
                                            .get();
                            List<Long> expected = new ArrayList<>();
                            for (Pair<Object, Long> value : data) {
                                int low = comparator.compare(value.getKey(), bounds[0]);
                                int high = comparator.compare(value.getKey(), bounds[1]);
                                if ((low > 0 || lowerInclusive && low == 0)
                                        && (high < 0 || upperInclusive && high == 0)) {
                                    expected.add(value.getValue() + 1000L);
                                }
                            }
                            assertResult(result.result(), expected);
                            assertThat(result.contributingFieldIds()).containsExactly(1);
                            // File pruning skips empty ranges before reaching the BTree reader.
                            int boundsOrder = comparator.compare(bounds[0], bounds[1]);
                            if (boundsOrder < 0
                                    || (boundsOrder == 0 && lowerInclusive && upperInclusive)) {
                                verify(btreeReader)
                                        .visitRange(
                                                bounds[0],
                                                bounds[1],
                                                lowerInclusive,
                                                upperInclusive);
                            }
                            verifyNoMoreInteractions(btreeReader);
                        }
                    }
                }
            }
        }
    }

    private int firstStrictlyGreaterKeyIndex() {
        for (int i = 1; i < dataNum; i++) {
            if (comparator.compare(data.get(i - 1).getKey(), data.get(i).getKey()) < 0) {
                return i;
            }
        }
        return -1;
    }

    @TestTemplate
    public void testGlobalTopNCandidatesAcrossFiles() throws Exception {
        int limit = 5;
        List<GlobalIndexIOMeta> written = writeData();
        FieldRef ref = new FieldRef(1, "testField", dataType);

        try (GlobalIndexReader reader =
                globalIndexer.createReader(
                        fileReader, written, dataNum, null, newDirectExecutorService())) {
            GlobalIndexResult result =
                    reader.visitTopN(new TopN(ref, DESCENDING, NULLS_LAST, limit)).join().get();
            assertThat(result.results().getLongCardinality()).isEqualTo(limit);

            Object boundary = data.get(dataNum - limit).getKey();
            Object[] valuesByRowId = new Object[dataNum];
            data.forEach(pair -> valuesByRowId[pair.getValue().intValue()] = pair.getKey());
            for (long rowId : result.results()) {
                assertThat(comparator.compare(valuesByRowId[(int) rowId], boundary))
                        .isGreaterThanOrEqualTo(0);
            }

            GlobalIndexResult ascending =
                    reader.visitTopN(new TopN(ref, ASCENDING, NULLS_LAST, limit)).join().get();
            assertThat(ascending.results().getLongCardinality()).isEqualTo(limit);
            boundary = data.get(limit - 1).getKey();
            for (long rowId : ascending.results()) {
                assertThat(comparator.compare(valuesByRowId[(int) rowId], boundary))
                        .isLessThanOrEqualTo(0);
            }
        }
    }

    @TestTemplate
    public void testFallbackScanDisabledByBudget() throws Exception {
        options.set(BTreeIndexOptions.BTREE_INDEX_FALLBACK_SCAN_MAX_SIZE, MemorySize.ofBytes(1));
        globalIndexer =
                new BTreeGlobalIndexer(
                        Collections.singletonList(new DataField(1, "testField", dataType)),
                        options);

        List<GlobalIndexIOMeta> written = writeData();
        FieldRef ref = new FieldRef(1, "testField", dataType);
        Object literal = data.get(dataNum / 2).getKey();
        Object min = data.get(0).getKey();
        Object max = data.get(dataNum - 1).getKey();

        try (GlobalIndexReader reader =
                globalIndexer.createReader(
                        fileReader, written, dataNum, null, newDirectExecutorService())) {
            assertResult(reader.visitBetween(ref, min, max).join().get(), filter(obj -> true));

            GlobalIndexResult result = reader.visitEqual(ref, literal).join().get();
            assertResult(result, filter(obj -> comparator.compare(obj, literal) == 0));
        }
    }

    @TestTemplate
    public void testFallbackBudgetUsesSelectedFiles() throws Exception {
        int split = firstStrictlyGreaterKeyIndex();
        if (split <= 0 || split >= dataNum) {
            return;
        }

        List<GlobalIndexIOMeta> written = new ArrayList<>(2);
        written.add(writeData(data.subList(0, split)));
        written.add(writeData(data.subList(split, dataNum)));

        options.set(
                BTreeIndexOptions.BTREE_INDEX_FALLBACK_SCAN_MAX_SIZE,
                MemorySize.ofBytes(written.get(1).fileSize()));
        globalIndexer =
                new BTreeGlobalIndexer(
                        Collections.singletonList(new DataField(1, "testField", dataType)),
                        options);

        FieldRef ref = new FieldRef(1, "testField", dataType);
        Object min = data.get(0).getKey();
        Object max = data.get(dataNum - 1).getKey();
        Object secondFileMin = data.get(split).getKey();

        try (GlobalIndexReader reader =
                globalIndexer.createReader(
                        fileReader, written, dataNum, null, newDirectExecutorService())) {
            assertResult(reader.visitBetween(ref, min, max).join().get(), filter(obj -> true));

            GlobalIndexResult result = reader.visitGreaterOrEqual(ref, secondFileMin).join().get();
            assertResult(result, filter(obj -> comparator.compare(obj, secondFileMin) >= 0));
        }
    }

    @TestTemplate
    public void testAllMatchAvoidsOpeningBTreeFiles() throws Exception {
        Object literal = data.get(dataNum / 2).getKey();
        List<GlobalIndexIOMeta> written =
                Arrays.asList(
                        writeData(Arrays.asList(Pair.of(literal, 0L), Pair.of(literal, 2L))),
                        writeData(Arrays.asList(Pair.of(literal, 1L), Pair.of(literal, 3L))));
        CountingGlobalIndexFileReader countingReader = new CountingGlobalIndexFileReader();
        FieldRef ref = new FieldRef(1, "testField", dataType);
        try (GlobalIndexReader reader =
                new OffsetGlobalIndexReader(
                        globalIndexer.createReader(
                                countingReader, written, 4, null, newDirectExecutorService()),
                        1000L,
                        1003L)) {
            assertRows(reader.visitEqual(ref, literal).join().get(), 1000L, 1001L, 1002L, 1003L);
            assertRows(
                    reader.visitGreaterOrEqual(ref, literal).join().get(),
                    1000L,
                    1001L,
                    1002L,
                    1003L);
            assertRows(
                    reader.visitLessOrEqual(ref, literal).join().get(), 1000L, 1001L, 1002L, 1003L);
            assertRows(
                    reader.visitBetween(ref, literal, literal).join().get(),
                    1000L,
                    1001L,
                    1002L,
                    1003L);
            Object lower = data.get(0).getKey();
            Object upper = data.get(dataNum - 1).getKey();
            if (comparator.compare(lower, literal) < 0) {
                assertRows(
                        reader.visitGreaterThan(ref, lower).join().get(),
                        1000L,
                        1001L,
                        1002L,
                        1003L);
            }
            if (comparator.compare(upper, literal) > 0) {
                assertRows(
                        reader.visitLessThan(ref, upper).join().get(), 1000L, 1001L, 1002L, 1003L);
            }
            assertRows(reader.visitNotEqual(ref, literal).join().get());
            assertRows(reader.visitLessThan(ref, literal).join().get());
            assertRows(reader.visitGreaterThan(ref, literal).join().get());
            assertRows(reader.visitEqual(ref, null).join().get());
            assertThat(countingReader.openedFiles).isEmpty();
        }
    }

    @TestTemplate
    public void testAllMatchRangeDoesNotConsumeScanBudget() throws Exception {
        options.set(BTreeIndexOptions.BTREE_INDEX_FALLBACK_SCAN_MAX_SIZE, MemorySize.ofBytes(1));
        globalIndexer =
                new BTreeGlobalIndexer(
                        Collections.singletonList(new DataField(1, "testField", dataType)),
                        options);
        List<GlobalIndexIOMeta> written = writeData();
        Object min = data.get(0).getKey();
        Object max = data.get(dataNum - 1).getKey();
        FieldRef ref = new FieldRef(1, "testField", dataType);
        CountingGlobalIndexFileReader countingReader = new CountingGlobalIndexFileReader();
        try (GlobalIndexReader reader =
                globalIndexer.createReader(
                        countingReader, written, dataNum, null, newDirectExecutorService())) {
            assertResult(reader.visitBetween(ref, min, max).join().get(), filter(obj -> true));
            assertResult(reader.visitGreaterOrEqual(ref, min).join().get(), filter(obj -> true));
            assertResult(reader.visitLessOrEqual(ref, max).join().get(), filter(obj -> true));
            assertThat(countingReader.openedFiles).isEmpty();
            assertThat(reader.visitLessThan(ref, max).join()).isEmpty();
        }
    }

    @TestTemplate
    public void testAllMatchFallsBackForNullsAndIncompleteCoverage() throws Exception {
        Object literal = data.get(dataNum / 2).getKey();
        FieldRef ref = new FieldRef(1, "testField", dataType);
        GlobalIndexIOMeta sparse =
                writeData(Arrays.asList(Pair.of(literal, 1L), Pair.of(literal, 3L)));
        GlobalIndexIOMeta withNulls =
                writeData(
                        Arrays.asList(
                                Pair.of(null, 0L),
                                Pair.of(literal, 1L),
                                Pair.of(null, 2L),
                                Pair.of(literal, 3L)));
        // a separate file, so it is not served by blocks cached while reading the sparse one
        GlobalIndexIOMeta sparseCopy =
                writeData(Arrays.asList(Pair.of(literal, 1L), Pair.of(literal, 3L)));
        GlobalIndexIOMeta unknownCount =
                new GlobalIndexIOMeta(
                        sparseCopy.filePath(), sparseCopy.fileSize(), sparseCopy.metadata());
        for (GlobalIndexIOMeta meta : Arrays.asList(sparse, withNulls, unknownCount)) {
            CountingGlobalIndexFileReader countingReader = new CountingGlobalIndexFileReader();
            try (GlobalIndexReader reader =
                    globalIndexer.createReader(
                            countingReader,
                            Collections.singletonList(meta),
                            4,
                            null,
                            newDirectExecutorService())) {
                assertRows(reader.visitEqual(ref, literal).join().get(), 1L, 3L);
                assertThat(countingReader.openedFiles).containsExactly(meta.filePath());
            }
        }
    }

    @TestTemplate
    public void testAllMatchRequiresEveryFileToMatch() throws Exception {
        Object min = data.get(0).getKey();
        Object max = data.get(dataNum - 1).getKey();
        if (comparator.compare(min, max) == 0) {
            return;
        }
        List<GlobalIndexIOMeta> written =
                Arrays.asList(writeData(singletonData(min, 0L)), writeData(singletonData(max, 1L)));
        CountingGlobalIndexFileReader countingReader = new CountingGlobalIndexFileReader();
        FieldRef ref = new FieldRef(1, "testField", dataType);
        try (GlobalIndexReader reader =
                globalIndexer.createReader(
                        countingReader, written, 2, null, newDirectExecutorService())) {
            assertRows(reader.visitEqual(ref, min).join().get(), 0L);
            assertRows(reader.visitLessThan(ref, max).join().get(), 0L);
            assertThat(countingReader.openedFiles).containsExactly(written.get(0).filePath());
        }
    }

    @TestTemplate
    public void testRowRangesClippedToTotalRowCountForAllMatchAndComplement() throws Exception {
        Object literal = data.get(dataNum / 2).getKey();
        List<GlobalIndexIOMeta> written =
                Arrays.asList(
                        writeData(Arrays.asList(Pair.of(literal, 0L), Pair.of(literal, 2L))),
                        writeData(Arrays.asList(Pair.of(literal, 1L), Pair.of(literal, 3L))));
        FieldRef ref = new FieldRef(1, "testField", dataType);
        List<Range> wideRanges = Arrays.asList(new Range(1, 2), new Range(10, 20));
        try (GlobalIndexReader reader =
                globalIndexer.createReader(
                        fileReader, written, 4, wideRanges, newDirectExecutorService())) {
            assertRows(reader.visitEqual(ref, literal).join().get(), 1L, 2L);
            assertRows(reader.visitIsNotNull(ref).join().get(), 1L, 2L);
            assertRows(reader.visitNotEqual(ref, literal).join().get());
            assertRows(reader.visitNotIn(ref, Collections.singletonList(literal)).join().get());
        }
        try (GlobalIndexReader reader =
                globalIndexer.createReader(
                        fileReader, written, 4, wideRanges, newDirectExecutorService())) {
            Object other = data.get(0).getKey();
            if (comparator.compare(other, literal) != 0) {
                assertRows(reader.visitNotEqual(ref, other).join().get(), 1L, 2L);
                assertRows(
                        reader.visitNotIn(ref, Collections.singletonList(other)).join().get(),
                        1L,
                        2L);
            }
        }
    }

    @TestTemplate
    public void testOffsetRangeComplementAvoidsOpeningAllBTreeFiles() throws Exception {
        if (!(dataType instanceof IntType)) {
            // The test uses Integer literals; file pruning itself is independent of the key type.
            return;
        }

        List<GlobalIndexIOMeta> written = new ArrayList<>();
        written.add(writeData(singletonData(1, 0L)));
        written.add(writeData(singletonData(100, 1L)));
        written.add(writeData(singletonData(200, 2L)));
        written.add(writeData(singletonData(null, 3L)));

        CountingGlobalIndexFileReader countingReader = new CountingGlobalIndexFileReader();
        FieldRef ref = new FieldRef(1, "testField", dataType);
        try (GlobalIndexReader reader =
                new OffsetGlobalIndexReader(
                        globalIndexer.createReader(
                                countingReader, written, 4, null, newDirectExecutorService()),
                        1000L,
                        1003L)) {
            GlobalIndexResult result = reader.visitNotEqual(ref, 100).join().get();

            assertRows(result, 1000L, 1002L);
            assertThat(countingReader.openedFiles).hasSize(2);
        }
    }

    @TestTemplate
    public void testUnorderedIterator() throws Exception {
        // Set some null values
        for (int i = dataNum - 1; i >= dataNum * 0.85; i--) {
            data.get(i).setLeft(null);
        }

        List<GlobalIndexIOMeta> written = writeData();

        Comparator<Object> nullComparator = Comparator.nullsFirst(comparator);

        // Build expected map from original data
        Map<Object, Set<Long>> expectedMap = new TreeMap<>(nullComparator);
        for (Pair<Object, Long> pair : data) {
            Object key = pair.getKey();
            Long rowId = pair.getValue();

            if (!expectedMap.containsKey(key)) {
                expectedMap.put(key, new TreeSet<>());
            }
            expectedMap.get(key).add(rowId);
        }

        Map<Object, Set<Long>> actualMap = new TreeMap<>(nullComparator);

        GlobalIndexCache cache = new GlobalIndexCache();
        for (GlobalIndexIOMeta index : written) {
            try (BTreeIndexReader reader =
                    new BTreeIndexReader(keySerializer, fileReader, index, cache, null)) {

                TreeSet<Long> nullRowIds = new TreeSet<>();
                reader.scanNullRowIds(nullRowIds::add);
                if (!nullRowIds.isEmpty()) {
                    if (!actualMap.containsKey(null)) {
                        actualMap.put(null, new TreeSet<>());
                    }
                    actualMap.get(null).addAll(nullRowIds);
                }

                BTreeIndexReader.EntryIterator iter = reader.entryIterator();

                // Collect all entries from iterator
                while (iter.hasNext()) {
                    KeyRowIds entry = iter.next();
                    Object key = entry.key();
                    long[] rowIds = entry.rowIds();

                    if (!actualMap.containsKey(key)) {
                        actualMap.put(key, new TreeSet<>());
                    }
                    for (long rowId : rowIds) {
                        actualMap.get(key).add(rowId);
                    }
                }
            }
        }

        // Verify all keys are present
        assertThat(actualMap.keySet()).containsExactlyElementsOf(expectedMap.keySet());

        // Verify all rowIds for each key
        for (Object key : expectedMap.keySet()) {
            assertThat(actualMap.get(key))
                    .as("RowIds for key: " + key)
                    .containsExactlyElementsOf(expectedMap.get(key));
        }
    }

    /**
     * Exercise concurrent queries, lazy null bitmaps and block loading while twenty files compete
     * for small metadata and content caches.
     */
    @TestTemplate
    public void testConcurrentAccess() throws Exception {
        Options stressOptions = new Options();
        stressOptions.set(BTreeIndexOptions.BTREE_INDEX_BLOCK_SIZE, MemorySize.ofKibiBytes(4));
        GlobalIndexCache cache = new GlobalIndexCache(8 << 10, 56 << 10);
        BTreeGlobalIndexer stressIndexer =
                new BTreeGlobalIndexer(
                        Collections.singletonList(new DataField(1, "testField", dataType)),
                        stressOptions);

        // Inject null values at the tail to test isNull/isNotNull under concurrency
        for (int i = dataNum - 1; i >= dataNum * 0.9; i--) {
            data.get(i).setLeft(null);
        }

        int fileNum = 20;
        List<GlobalIndexIOMeta> written = new ArrayList<>(fileNum);
        int currentStart = 0;
        int recordPerFile = dataNum / fileNum;
        while (currentStart < dataNum) {
            int nextStart = Math.min(currentStart + recordPerFile, dataNum);
            written.add(writeDataWithIndexer(stressIndexer, data.subList(currentStart, nextStart)));
            currentStart = nextStart;
        }

        // Real multi-threaded executor for the reader's internal file-level parallelism
        ExecutorService readerExecutor = Executors.newFixedThreadPool(8);
        try (GlobalIndexReader reader =
                stressIndexer.createReader(
                        fileReader, written, dataNum, null, readerExecutor, cache)) {
            FieldRef ref = new FieldRef(1, "testField", dataType);

            int concurrency = 16;
            int queriesPerThread = 15;
            CyclicBarrier barrier = new CyclicBarrier(concurrency);
            ExecutorService testExecutor = Executors.newFixedThreadPool(concurrency);
            List<Future<?>> futures = new ArrayList<>();

            for (int t = 0; t < concurrency; t++) {
                int threadId = t;
                futures.add(
                        testExecutor.submit(
                                () -> {
                                    try {
                                        barrier.await();
                                    } catch (Exception e) {
                                        throw new RuntimeException(e);
                                    }
                                    Random random = new Random(threadId);
                                    for (int i = 0; i < queriesPerThread; i++) {
                                        runRandomQuery(ref, random, reader);
                                    }
                                }));
            }

            testExecutor.shutdown();
            for (Future<?> f : futures) {
                f.get(120, TimeUnit.SECONDS);
            }
            assertThat(cache.metadata().retainedBytes()).isBetween(1L, cache.metadata().maxBytes());
            assertThat(cache.content().retainedBytes()).isBetween(1L, cache.content().maxBytes());
        } finally {
            readerExecutor.shutdown();
        }
    }

    private GlobalIndexIOMeta writeDataWithIndexer(
            BTreeGlobalIndexer indexer, List<Pair<Object, Long>> subData) throws IOException {
        GlobalIndexSingleColumnWriter indexWriter = indexer.createWriter(fileWriter);
        for (Pair<Object, Long> pair : subData) {
            indexWriter.write(pair.getKey(), pair.getValue());
        }
        List<ResultEntry> results = indexWriter.finish();
        Assertions.assertEquals(1, results.size());
        ResultEntry resultEntry = results.get(0);
        Path filePath = new Path(resultEntry.filePath());
        return new GlobalIndexIOMeta(
                filePath, fileIO.getFileSize(filePath), resultEntry.rowCount(), resultEntry.meta());
    }

    private List<Pair<Object, Long>> singletonData(Object key, long rowId) {
        List<Pair<Object, Long>> result = new ArrayList<>();
        result.add(Pair.of(key, rowId));
        return result;
    }

    private void assertRows(GlobalIndexResult indexResult, Long... expected) {
        List<Long> actual = new ArrayList<>();
        for (Long rowId : indexResult.results()) {
            actual.add(rowId);
        }
        assertThat(actual).containsExactlyInAnyOrder(expected);
    }

    /**
     * Regression test for deadlock when using {@link SemaphoredDelegatingExecutor}. Before the fix,
     * {@code LazyFilteredBTreeReader.visitParallel} submitted tasks to the executor (acquiring
     * permits), and the visitor inside {@code BTreeIndexReader.supplyResult} submitted nested tasks
     * to the same executor (needing more permits), causing deadlock when permits were exhausted.
     */
    @TestTemplate
    public void testNoDeadlockWithSemaphoredExecutor() throws Exception {
        List<GlobalIndexIOMeta> written = writeData();

        // Permit count (2) is smaller than file count (10), which would have triggered
        // the deadlock before the fix: Level 1 tasks hold permits while Level 2 tasks
        // wait for permits from the same pool.
        ExecutorService baseExecutor = Executors.newFixedThreadPool(4);
        ExecutorService semaphoredExecutor =
                new SemaphoredDelegatingExecutor(baseExecutor, 2, false);

        try (GlobalIndexReader reader =
                globalIndexer.createReader(
                        fileReader, written, dataNum, null, semaphoredExecutor)) {
            FieldRef ref = new FieldRef(1, "testField", dataType);

            Random random = new Random(42);
            for (int i = 0; i < 10; i++) {
                int idx = random.nextInt(dataNum);
                Object literal = data.get(idx).getKey();

                GlobalIndexResult result = reader.visitEqual(ref, literal).join().get();
                assertResult(result, filter(obj -> comparator.compare(obj, literal) == 0));

                result = reader.visitLessThan(ref, literal).join().get();
                assertResult(result, filter(obj -> comparator.compare(obj, literal) < 0));

                List<Object> inLiterals = new ArrayList<>();
                for (int j = 0; j < 5; j++) {
                    inLiterals.add(data.get(random.nextInt(dataNum)).getKey());
                }
                TreeSet<Object> inSet = new TreeSet<>(comparator);
                inSet.addAll(inLiterals);
                result = reader.visitIn(ref, inLiterals).join().get();
                assertResult(result, filter(inSet::contains));
            }
        } finally {
            baseExecutor.shutdown();
        }
    }

    @SuppressWarnings("OptionalGetWithoutIsPresent")
    private void runRandomQuery(FieldRef ref, Random random, GlobalIndexReader reader) {
        int queryType = random.nextInt(11);
        int idx = random.nextInt(dataNum);
        Object literal = data.get(idx).getKey();
        GlobalIndexResult result;

        switch (queryType) {
            case 0: // equal
                if (literal == null) {
                    return;
                }
                result = reader.visitEqual(ref, literal).join().get();
                assertResult(
                        result,
                        filter(obj -> obj != null && comparator.compare(obj, literal) == 0));
                break;
            case 1: // lessThan
                if (literal == null) {
                    return;
                }
                result = reader.visitLessThan(ref, literal).join().get();
                assertResult(
                        result, filter(obj -> obj != null && comparator.compare(obj, literal) < 0));
                break;
            case 2: // greaterOrEqual
                if (literal == null) {
                    return;
                }
                result = reader.visitGreaterOrEqual(ref, literal).join().get();
                assertResult(
                        result,
                        filter(obj -> obj != null && comparator.compare(obj, literal) >= 0));
                break;
            case 3: // lessOrEqual
                if (literal == null) {
                    return;
                }
                result = reader.visitLessOrEqual(ref, literal).join().get();
                assertResult(
                        result,
                        filter(obj -> obj != null && comparator.compare(obj, literal) <= 0));
                break;
            case 4: // greaterThan
                if (literal == null) {
                    return;
                }
                result = reader.visitGreaterThan(ref, literal).join().get();
                assertResult(
                        result, filter(obj -> obj != null && comparator.compare(obj, literal) > 0));
                break;
            case 5: // notEqual
                if (literal == null) {
                    return;
                }
                result = reader.visitNotEqual(ref, literal).join().get();
                assertResult(
                        result,
                        filter(obj -> obj != null && comparator.compare(obj, literal) != 0));
                break;
            case 6: // between
                if (literal == null) {
                    return;
                }
                int toIdx = Math.min(idx + random.nextInt(200) + 1, dataNum - 1);
                Object toLiteral = data.get(toIdx).getKey();
                if (toLiteral == null) {
                    return;
                }
                result = reader.visitBetween(ref, literal, toLiteral).join().get();
                assertResult(
                        result,
                        filter(
                                obj ->
                                        obj != null
                                                && comparator.compare(obj, toLiteral) <= 0
                                                && comparator.compare(obj, literal) >= 0));
                break;
            case 7: // in — many sub-queries hitting cache concurrently
                {
                    List<Object> inLiterals = new ArrayList<>();
                    for (int j = 0; j < 20; j++) {
                        Object l = data.get(random.nextInt(dataNum)).getKey();
                        if (l != null) {
                            inLiterals.add(l);
                        }
                    }
                    if (inLiterals.isEmpty()) {
                        return;
                    }
                    TreeSet<Object> inSet = new TreeSet<>(comparator);
                    inSet.addAll(inLiterals);
                    result = reader.visitIn(ref, inLiterals).join().get();
                    assertResult(result, filter(obj -> obj != null && inSet.contains(obj)));
                    break;
                }
            case 8: // notIn
                {
                    List<Object> notInLiterals = new ArrayList<>();
                    for (int j = 0; j < 20; j++) {
                        Object l = data.get(random.nextInt(dataNum)).getKey();
                        if (l != null) {
                            notInLiterals.add(l);
                        }
                    }
                    if (notInLiterals.isEmpty()) {
                        return;
                    }
                    TreeSet<Object> notInSet = new TreeSet<>(comparator);
                    notInSet.addAll(notInLiterals);
                    result = reader.visitNotIn(ref, notInLiterals).join().get();
                    assertResult(result, filter(obj -> obj != null && !notInSet.contains(obj)));
                    break;
                }
            case 9: // isNull — tests LazyField<nullBitmap> concurrent init
                result = reader.visitIsNull(ref).join().get();
                assertResult(result, filter(Objects::isNull));
                break;
            case 10: // isNotNull
                result = reader.visitIsNotNull(ref).join().get();
                assertResult(result, filter(Objects::nonNull));
                break;
            default:
                break;
        }
    }

    private class CountingGlobalIndexFileReader implements GlobalIndexFileReader {

        private final Set<Path> openedFiles = new HashSet<>();

        @Override
        public SeekableInputStream getInputStream(GlobalIndexIOMeta meta) throws IOException {
            openedFiles.add(meta.filePath());
            return fileReader.getInputStream(meta);
        }
    }
}
