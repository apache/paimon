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

import org.apache.paimon.data.BinaryString;
import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.globalindex.GlobalIndexCache;
import org.apache.paimon.globalindex.GlobalIndexIOMeta;
import org.apache.paimon.globalindex.GlobalIndexReader;
import org.apache.paimon.globalindex.GlobalIndexResult;
import org.apache.paimon.memory.MemorySlice;
import org.apache.paimon.memory.MemorySliceOutput;
import org.apache.paimon.options.Options;
import org.apache.paimon.predicate.FieldRef;
import org.apache.paimon.predicate.TopN;
import org.apache.paimon.testutils.junit.parameterized.ParameterizedTestExtension;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypeFamily;
import org.apache.paimon.utils.IOUtils;
import org.apache.paimon.utils.Pair;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.RoaringNavigableMap64;

import org.junit.jupiter.api.TestTemplate;
import org.junit.jupiter.api.extension.ExtendWith;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;

import static org.apache.paimon.predicate.SortValue.NullOrdering.NULLS_FIRST;
import static org.apache.paimon.predicate.SortValue.NullOrdering.NULLS_LAST;
import static org.apache.paimon.predicate.SortValue.SortDirection.ASCENDING;
import static org.apache.paimon.predicate.SortValue.SortDirection.DESCENDING;
import static org.apache.paimon.shade.guava30.com.google.common.util.concurrent.MoreExecutors.newDirectExecutorService;
import static org.assertj.core.api.Assertions.assertThat;

/** Test for {@link BTreeIndexReader} to read a single file. */
@ExtendWith(ParameterizedTestExtension.class)
public class BTreeIndexReaderTest extends AbstractIndexReaderTest {

    public BTreeIndexReaderTest(List<Object> args) {
        super(args);
    }

    @Override
    protected GlobalIndexReader prepareDataAndCreateReader() throws Exception {
        GlobalIndexIOMeta written = writeData(data);
        return globalIndexer.createReader(
                fileReader,
                Collections.singletonList(written),
                dataNum,
                null,
                newDirectExecutorService());
    }

    @TestTemplate
    public void testLegacyNullBounds() throws Exception {
        GlobalIndexCache cache = new GlobalIndexCache();
        boolean stringType = dataType.is(DataTypeFamily.CHARACTER_STRING);
        for (boolean onlyNulls : new boolean[] {true, false}) {
            if (!stringType && !onlyNulls) {
                continue;
            }
            Object key = stringType ? BinaryString.EMPTY_UTF8 : data.get(0).getKey();
            Object value = onlyNulls ? null : key;
            Options options = new Options();
            options.set(BTreeIndexOptions.BTREE_INDEX_FILE_VERSION, 1);
            BTreeGlobalIndexer indexer =
                    new BTreeGlobalIndexer(
                            Collections.singletonList(new DataField(1, "testField", dataType)),
                            options);
            GlobalIndexIOMeta written =
                    writeData(
                            Arrays.asList(
                                    Pair.of(value, 0L), Pair.of(null, 1L), Pair.of(value, 2L)),
                            indexer.createWriter(fileWriter));
            MemorySliceOutput legacyMeta = new MemorySliceOutput(9);
            legacyMeta.writeInt(0);
            legacyMeta.writeInt(0);
            legacyMeta.writeByte(1);
            GlobalIndexIOMeta legacy =
                    new GlobalIndexIOMeta(
                            written.filePath(),
                            written.fileSize(),
                            written.rowCount(),
                            legacyMeta.toSlice().copyBytes());
            List<Long> expected = onlyNulls ? Collections.emptyList() : Arrays.asList(0L, 2L);
            try (BTreeIndexReader reader =
                    new BTreeIndexReader(keySerializer, fileReader, legacy, cache, null)) {
                assertResult(reader.visitEqual(key).get(), expected);
                assertResult(reader.visitGreaterOrEqual(key).get(), expected);
                assertResult(reader.visitLessOrEqual(key).get(), expected);
                assertResult(reader.visitIsNotNull().get(), expected);
                assertResult(
                        reader.visitIsNull().get(),
                        onlyNulls ? Arrays.asList(0L, 1L, 2L) : Collections.singletonList(1L));
                if (stringType) {
                    assertResult(reader.visitStartsWith(BinaryString.EMPTY_UTF8).get(), expected);
                }
                TopN topN =
                        new TopN(new FieldRef(1, "testField", dataType), ASCENDING, NULLS_LAST, 1);
                assertThat(reader.visitTopN(topN).get().results()).containsExactly(0L);
            }
        }
    }

    @TestTemplate
    public void testLocalRowRanges() throws Exception {
        for (int index = dataNum - 100; index < dataNum; index++) {
            data.get(index).setLeft(null);
        }
        GlobalIndexIOMeta written = writeData(data);
        FieldRef field = new FieldRef(1, "testField", dataType);
        Object literal = data.get(dataNum / 2).getKey();
        List<Range> ranges = Arrays.asList(new Range(2, 8), new Range(30, 50));
        RoaringNavigableMap64 allowed = GlobalIndexResult.fromRanges(ranges).results();
        try (GlobalIndexReader full =
                        globalIndexer.createReader(
                                fileReader,
                                Collections.singletonList(written),
                                dataNum,
                                null,
                                newDirectExecutorService());
                GlobalIndexReader local =
                        globalIndexer.createReader(
                                fileReader,
                                Collections.singletonList(written),
                                dataNum,
                                ranges,
                                newDirectExecutorService())) {
            assertThat(local.visitIsNull(field).join().get().results())
                    .containsExactlyElementsOf(
                            RoaringNavigableMap64.and(
                                    allowed, full.visitIsNull(field).join().get().results()));
            assertThat(local.visitEqual(field, literal).join().get().results())
                    .containsExactlyElementsOf(
                            RoaringNavigableMap64.and(
                                    allowed,
                                    full.visitEqual(field, literal).join().get().results()));
            assertThat(
                            local.visitBetween(
                                            field,
                                            data.get(0).getKey(),
                                            data.get(dataNum - 101).getKey())
                                    .join()
                                    .get()
                                    .results())
                    .containsExactlyElementsOf(
                            RoaringNavigableMap64.and(
                                    allowed,
                                    full.visitBetween(
                                                    field,
                                                    data.get(0).getKey(),
                                                    data.get(dataNum - 101).getKey())
                                            .join()
                                            .get()
                                            .results()));
            assertThat(local.visitNotEqual(field, literal).join().get().results())
                    .containsExactlyElementsOf(
                            RoaringNavigableMap64.and(
                                    allowed,
                                    full.visitNotEqual(field, literal).join().get().results()));
            assertThat(
                            local.visitNotIn(field, Collections.singletonList(literal))
                                    .join()
                                    .get()
                                    .results())
                    .containsExactlyElementsOf(
                            RoaringNavigableMap64.and(
                                    allowed,
                                    full.visitNotIn(field, Collections.singletonList(literal))
                                            .join()
                                            .get()
                                            .results()));
            assertThat(local.visitIsNotNull(field).join().get().results())
                    .containsExactlyElementsOf(
                            RoaringNavigableMap64.and(
                                    allowed, full.visitIsNotNull(field).join().get().results()));
            Object[] valuesByRowId = valuesByRowId();
            for (boolean ascending : new boolean[] {true, false}) {
                for (boolean nullsFirst : new boolean[] {true, false}) {
                    TopN topN =
                            new TopN(
                                    field,
                                    ascending ? ASCENDING : DESCENDING,
                                    nullsFirst ? NULLS_FIRST : NULLS_LAST,
                                    5);
                    RoaringNavigableMap64 topNResult = local.visitTopN(topN).join().get().results();
                    assertThat(topNResult).hasSize(5);
                    for (long rowId : topNResult) {
                        assertThat(allowed.contains(rowId)).isTrue();
                    }
                    List<Long> expectedTopN =
                            expectedTopN(
                                    allowed, valuesByRowId, ascending, nullsFirst, 5, comparator);
                    assertThat(topNResult).containsExactlyInAnyOrderElementsOf(expectedTopN);
                }
            }
        }
    }

    @TestTemplate
    public void testDirectReaderNullLiteralsAndTopNFilter() throws Exception {
        for (int version : new int[] {BTreeFileFooter.VERSION_1, BTreeFileFooter.VERSION_2}) {
            Options versionOptions = new Options();
            versionOptions.set(BTreeIndexOptions.BTREE_INDEX_FILE_VERSION, version);
            BTreeGlobalIndexer indexer =
                    new BTreeGlobalIndexer(
                            Collections.singletonList(new DataField(1, "testField", dataType)),
                            versionOptions);
            Object v0 = data.get(0).getKey();
            Object v1 = data.get(dataNum / 2).getKey();
            Object v2 = data.get(dataNum - 1).getKey();
            List<Pair<Object, Long>> rows =
                    Arrays.asList(
                            Pair.of(v0, 0L),
                            Pair.of(null, 1L),
                            Pair.of(v1, 2L),
                            Pair.of(v2, 3L),
                            Pair.of(null, 4L));
            GlobalIndexIOMeta written = writeData(rows, indexer.createWriter(fileWriter));
            RoaringNavigableMap64 filter = new RoaringNavigableMap64();
            filter.add(2L);
            filter.add(4L);
            GlobalIndexCache cache = new GlobalIndexCache();
            try (BTreeIndexReader reader =
                    new BTreeIndexReader(keySerializer, fileReader, written, cache, filter)) {
                assertThat(reader.visitEqual(null).get().results()).isEmpty();
                assertThat(reader.visitNotEqual(null).get().results()).isEmpty();
                assertThat(reader.visitLessThan(null).get().results()).isEmpty();
                assertThat(reader.visitLessOrEqual(null).get().results()).isEmpty();
                assertThat(reader.visitGreaterThan(null).get().results()).isEmpty();
                assertThat(reader.visitGreaterOrEqual(null).get().results()).isEmpty();
                assertThat(reader.visitStartsWith(null).get().results()).isEmpty();
                assertThat(reader.visitRange(null, v2, true, true).get().results()).isEmpty();
                assertThat(reader.visitRange(v0, null, true, true).get().results()).isEmpty();
                assertThat(reader.visitBetween(null, v2).get().results()).isEmpty();
                assertThat(reader.visitBetween(v0, null).get().results()).isEmpty();
                assertThat(reader.visitNotIn(Arrays.asList(v0, null)).get().results()).isEmpty();

                if (comparator.compare(v1, v0) != 0) {
                    assertThat(reader.visitNotEqual(v0).get().results()).containsExactly(2L);
                    assertThat(reader.visitNotIn(Collections.singletonList(v0)).get().results())
                            .containsExactly(2L);
                }
                assertThat(reader.visitNotEqual(v1).get().results()).isEmpty();
                assertThat(reader.visitNotIn(Collections.singletonList(v1)).get().results())
                        .isEmpty();

                FieldRef field = new FieldRef(1, "testField", dataType);
                TopN nullsFirst = new TopN(field, ASCENDING, NULLS_FIRST, 2);
                assertThat(reader.visitTopN(nullsFirst).get().results())
                        .containsExactlyInAnyOrder(4L, 2L);
                TopN nullsLast = new TopN(field, DESCENDING, NULLS_LAST, 1);
                assertThat(reader.visitTopN(nullsLast).get().results()).containsExactly(2L);

                // EntryIterator must remain unfiltered.
                List<Long> allIterated = new ArrayList<>();
                BTreeIndexReader.EntryIterator iter = reader.entryIterator();
                while (iter.hasNext()) {
                    for (long rowId : iter.next().rowIds()) {
                        allIterated.add(rowId);
                    }
                }
                assertThat(allIterated).containsExactlyInAnyOrder(0L, 2L, 3L);
            }
        }
    }

    @TestTemplate
    public void testVersion1TopNRespectsRowIdFilter() {
        MemorySliceOutput output = new MemorySliceOutput(32);
        output.writeVarLenInt(4);
        output.writeVarLenLong(10);
        output.writeVarLenLong(20);
        output.writeVarLenLong(30);
        output.writeVarLenLong(40);
        RoaringNavigableMap64 filter = new RoaringNavigableMap64();
        filter.add(20L);
        filter.add(40L);
        assertThat(BTreeIndexReader.deserializeVersion1RowIds(output.toSlice(), 1, filter))
                .containsExactly(20L);
        assertThat(BTreeIndexReader.deserializeVersion1RowIds(output.toSlice(), 5, filter))
                .containsExactly(20L, 40L);
    }

    private static List<Long> expectedTopN(
            RoaringNavigableMap64 allowed,
            Object[] valuesByRowId,
            boolean ascending,
            boolean nullsFirst,
            int limit,
            Comparator<Object> keyComparator) {
        List<Long> candidates = new ArrayList<>();
        for (long rowId : allowed) {
            if (rowId >= 0 && rowId < valuesByRowId.length) {
                candidates.add(rowId);
            }
        }
        candidates.sort(
                (a, b) -> {
                    Object va = valuesByRowId[a.intValue()];
                    Object vb = valuesByRowId[b.intValue()];
                    if (va == null && vb == null) {
                        return Long.compare(a, b);
                    }
                    if (va == null) {
                        return nullsFirst ? -1 : 1;
                    }
                    if (vb == null) {
                        return nullsFirst ? 1 : -1;
                    }
                    int cmp = keyComparator.compare(va, vb);
                    if (cmp == 0) {
                        return Long.compare(a, b);
                    }
                    return ascending ? cmp : -cmp;
                });
        return candidates.subList(0, Math.min(limit, candidates.size()));
    }

    @TestTemplate
    public void testDescendingTopN() throws Exception {
        int limit = 20;
        FieldRef ref = new FieldRef(1, "testField", dataType);
        Object[] valuesByRowId = valuesByRowId();

        try (GlobalIndexReader reader = prepareDataAndCreateReader()) {
            GlobalIndexResult result =
                    reader.visitTopN(new TopN(ref, DESCENDING, NULLS_LAST, limit)).join().get();
            assertThat(result.results().getLongCardinality()).isEqualTo(limit);

            Object boundary = data.get(dataNum - limit).getKey();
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

            assertThat(
                            reader.visitTopN(new TopN(ref, DESCENDING, NULLS_LAST, 0))
                                    .join()
                                    .get()
                                    .results())
                    .isEmpty();
        }

        int nullCount = dataNum / 10;
        for (int i = dataNum - nullCount; i < dataNum; i++) {
            data.get(i).setLeft(null);
        }
        valuesByRowId = valuesByRowId();
        try (GlobalIndexReader reader = prepareDataAndCreateReader()) {
            GlobalIndexResult nullsFirst =
                    reader.visitTopN(new TopN(ref, DESCENDING, NULLS_FIRST, limit)).join().get();
            assertThat(nullsFirst.results().getLongCardinality()).isEqualTo(limit);
            for (long rowId : nullsFirst.results()) {
                assertThat(valuesByRowId[(int) rowId]).isNull();
            }

            GlobalIndexResult nullsLast =
                    reader.visitTopN(new TopN(ref, DESCENDING, NULLS_LAST, limit)).join().get();
            assertThat(nullsLast.results().getLongCardinality()).isEqualTo(limit);
            Object boundary = data.get(dataNum - nullCount - limit).getKey();
            for (long rowId : nullsLast.results()) {
                Object value = valuesByRowId[(int) rowId];
                assertThat(value).isNotNull();
                assertThat(comparator.compare(value, boundary)).isGreaterThanOrEqualTo(0);
            }

            GlobalIndexResult ascendingNullsFirst =
                    reader.visitTopN(new TopN(ref, ASCENDING, NULLS_FIRST, limit)).join().get();
            assertThat(ascendingNullsFirst.results().getLongCardinality()).isEqualTo(limit);
            for (long rowId : ascendingNullsFirst.results()) {
                assertThat(valuesByRowId[(int) rowId]).isNull();
            }

            GlobalIndexResult ascendingNullsLast =
                    reader.visitTopN(new TopN(ref, ASCENDING, NULLS_LAST, limit)).join().get();
            assertThat(ascendingNullsLast.results().getLongCardinality()).isEqualTo(limit);
            boundary = data.get(limit - 1).getKey();
            for (long rowId : ascendingNullsLast.results()) {
                Object value = valuesByRowId[(int) rowId];
                assertThat(value).isNotNull();
                assertThat(comparator.compare(value, boundary)).isLessThanOrEqualTo(0);
            }
        }
    }

    @TestTemplate
    public void testVersion1TopNOnlyDeserializesRemainingRowIds() throws Exception {
        MemorySliceOutput output = new MemorySliceOutput(16);
        output.writeVarLenInt(3);
        output.writeVarLenLong(10);
        output.writeVarLenLong(20);

        assertThat(BTreeIndexReader.deserializeVersion1RowIds(output.toSlice(), 2))
                .containsExactly(10L, 20L);
    }

    @TestTemplate
    public void testReadsVersion1File() throws Exception {
        assertReadsConfiguredFileVersion(BTreeFileFooter.VERSION_1);
    }

    @TestTemplate
    public void testReadsVersion2File() throws Exception {
        options.set(BTreeIndexOptions.BTREE_INDEX_FILE_VERSION, BTreeFileFooter.VERSION_2);
        options.set(BTreeIndexOptions.BTREE_INDEX_COMPRESSION, "lz4");
        assertReadsConfiguredFileVersion(BTreeFileFooter.VERSION_2);
    }

    private void assertReadsConfiguredFileVersion(int expectedFileVersion) throws Exception {
        GlobalIndexIOMeta written = writeData(data);
        assertFileVersion(written, expectedFileVersion);

        FieldRef ref = new FieldRef(1, "testField", dataType);
        Object literal = data.get(dataNum / 2).getKey();
        Object from = data.get(dataNum / 3).getKey();
        Object to = data.get(dataNum * 2 / 3).getKey();

        try (GlobalIndexReader reader =
                globalIndexer.createReader(
                        fileReader,
                        Collections.singletonList(written),
                        dataNum,
                        null,
                        newDirectExecutorService())) {
            assertResult(
                    reader.visitEqual(ref, literal).join().get(),
                    filter(value -> comparator.compare(value, literal) == 0));
            assertResult(
                    reader.visitBetween(ref, from, to).join().get(),
                    filter(
                            value ->
                                    comparator.compare(value, from) >= 0
                                            && comparator.compare(value, to) <= 0));
        }
    }

    private void assertFileVersion(GlobalIndexIOMeta written, int expectedFileVersion)
            throws Exception {
        byte[] footerBytes = new byte[BTreeFileFooter.ENCODED_LENGTH];
        try (SeekableInputStream input = fileReader.getInputStream(written)) {
            input.seek(written.fileSize() - BTreeFileFooter.ENCODED_LENGTH);
            IOUtils.readFully(input, footerBytes);
        }
        assertThat(BTreeFileFooter.readFooter(MemorySlice.wrap(footerBytes).toInput()).getVersion())
                .isEqualTo(expectedFileVersion);
    }

    private Object[] valuesByRowId() {
        Object[] values = new Object[dataNum];
        data.forEach(pair -> values[pair.getValue().intValue()] = pair.getKey());
        return values;
    }
}
