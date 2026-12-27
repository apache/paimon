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

package org.apache.paimon.mergetree;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.CoreOptions.SortEngine;
import org.apache.paimon.KeyValue;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.disk.BufferFileReader;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.mergetree.compact.MergeFunctionWrapper;
import org.apache.paimon.options.MemorySize;
import org.apache.paimon.options.Options;
import org.apache.paimon.reader.ReaderSupplier;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.reader.SizedReaderSupplier;
import org.apache.paimon.testutils.junit.parameterized.ParameterizedTestExtension;
import org.apache.paimon.testutils.junit.parameterized.Parameters;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowKind;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.FieldsComparator;
import org.apache.paimon.utils.IteratorRecordReader;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.TestTemplate;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;

import javax.annotation.Nullable;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.SocketTimeoutException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Test for {@link MergeSorter}. */
@ExtendWith(ParameterizedTestExtension.class)
public class MergeSorterTest {

    private static final int MEMORY_SIZE = 1024 * 1024 * 32;

    private final RowType keyType = RowType.builder().field("k", DataTypes.INT()).build();

    private final RowType valueType = RowType.builder().field("v", DataTypes.INT()).build();

    private final SortEngine sortEngine;

    @TempDir Path tempDir;

    private IOManager ioManager;
    private MergeSorter sorter;
    private int totalPages;

    public MergeSorterTest(SortEngine sortEngine) {
        this.sortEngine = sortEngine;
    }

    @SuppressWarnings("unused")
    @Parameters(name = "{0}")
    public static List<SortEngine> getVarSeg() {
        return Arrays.asList(SortEngine.LOSER_TREE, SortEngine.MIN_HEAP);
    }

    @BeforeEach
    public void beforeTest() {
        ioManager = IOManager.create(tempDir.toString());
        Options options = new Options();
        options.set(CoreOptions.SORT_SPILL_BUFFER_SIZE, new MemorySize(MEMORY_SIZE));
        options.set(CoreOptions.SORT_ENGINE, sortEngine);
        sorter = new MergeSorter(new CoreOptions(options), keyType, valueType, ioManager);
        totalPages = sorter.memoryPool().freePages();
    }

    @AfterEach
    public void afterTest() throws Exception {
        try (Stream<Path> paths = Files.walk(tempDir)) {
            assertThat(sorter.memoryPool().freePages()).isEqualTo(totalPages);
            assertThat(paths.filter(Files::isRegularFile)).isEmpty();
        } finally {
            ioManager.close();
        }
    }

    @TestTemplate
    public void testCloseReadersOnUncheckedIOException() {
        AtomicInteger closeCount = new AtomicInteger();
        RecordReader<KeyValue> first =
                new IteratorRecordReader<KeyValue>(Collections.emptyIterator()) {
                    @Override
                    public void close() {
                        closeCount.incrementAndGet();
                    }
                };
        UncheckedIOException failure =
                new UncheckedIOException(new IOException("Failed to read schema"));
        ReaderSupplier<KeyValue> second =
                () -> {
                    throw failure;
                };

        assertThatThrownBy(
                        () ->
                                sorter.mergeSortNoSpill(
                                        Arrays.asList(() -> first, second), null, null, null))
                .isSameAs(failure);
        assertThat(closeCount.get()).isEqualTo(1);
    }

    @TestTemplate
    public void testSortAndMerge() throws Exception {
        innerTest(null);
    }

    @TestTemplate
    public void testMergeSortNoSpillClosesOpenedReadersOnRuntimeFailure() {
        RuntimeException[] failures =
                new RuntimeException[] {
                    new UncheckedIOException(new SocketTimeoutException("timed out")),
                    new CancellationException("cancelled")
                };
        for (RuntimeException failure : failures) {
            AtomicInteger closed = new AtomicInteger();
            RecordReader<KeyValue> opened =
                    new RecordReader<KeyValue>() {
                        @Nullable
                        @Override
                        public RecordIterator<KeyValue> readBatch() {
                            return null;
                        }

                        @Override
                        public void close() throws IOException {
                            closed.incrementAndGet();
                            throw new IOException("close failure must not mask primary failure");
                        }
                    };
            assertThatThrownBy(
                            () ->
                                    sorter.mergeSortNoSpill(
                                            Arrays.asList(
                                                    () -> opened,
                                                    () -> {
                                                        throw failure;
                                                    }),
                                            Comparator.comparingInt(o -> o.getInt(0)),
                                            null,
                                            new TestMergeFunctionWrapper()))
                    .isSameAs(failure);
            assertThat(closed).hasValue(1);
        }
    }

    @TestTemplate
    public void testOriginalReaderOpenFailureAfterSpill() throws Exception {
        SocketTimeoutException failure = new SocketTimeoutException("timed out");
        RecordReader<KeyValue> spilled = singleRowReader();
        RecordReader<KeyValue> opened = singleRowReader();
        SizedReaderSupplier<KeyValue> failing = run(3, singleRowReader());
        when(failing.get()).thenThrow(failure);

        assertSpillFailure(Arrays.asList(run(1, spilled), run(2, opened), failing), failure);
        verify(spilled).close();
        verify(opened).close();
    }

    @TestTemplate
    public void testLaterSpillSourceReadFailure() throws Exception {
        IOException failure = new IOException("failed to read spill source");
        RecordReader<KeyValue> spilled = singleRowReader();
        RecordReader<KeyValue> failing = mock(RecordReader.class);
        RecordReader.RecordIterator<KeyValue> batch = mock(RecordReader.RecordIterator.class);
        when(failing.readBatch()).thenReturn(batch);
        when(batch.next()).thenThrow(failure);
        IOException closeFailure = new IOException("failed to close spill source");
        doThrow(closeFailure).when(failing).close();

        assertSpillFailure(
                Arrays.asList(
                        run(1, spilled),
                        run(2, failing),
                        run(3, singleRowReader()),
                        run(4, singleRowReader())),
                failure);
        verify(spilled).close();
        assertThat(failure.getSuppressed()).containsExactly(closeFailure);
        verify(batch).releaseBatch();
        verify(failing).close();
    }

    @TestTemplate
    public void testLaterSpilledReaderOpenFailure() throws Exception {
        IOException failure = new IOException("failed to open spilled reader");
        List<BufferFileReader> opened = new ArrayList<>();
        ioManager = spy(ioManager);
        doAnswer(
                        invocation -> {
                            if (!opened.isEmpty()) {
                                throw failure;
                            }
                            BufferFileReader reader =
                                    (BufferFileReader) invocation.callRealMethod();
                            opened.add(reader);
                            return reader;
                        })
                .when(ioManager)
                .createBufferFileReader(any());
        RecordReader<KeyValue> first = singleRowReader();
        RecordReader<KeyValue> second = singleRowReader();
        RecordReader<KeyValue> third = singleRowReader();
        RecordReader<KeyValue> fourth = singleRowReader();

        assertSpillFailure(
                Arrays.asList(run(1, first), run(2, second), run(3, third), run(4, fourth)),
                failure);
        verify(first).close();
        verify(second).close();
        verify(third).close();
        verify(fourth).close();
        assertThat(opened).hasSize(1);
        assertThat(opened.get(0).isClosed()).isTrue();
    }

    private void assertSpillFailure(List<SizedReaderSupplier<KeyValue>> runs, IOException failure) {
        Options options = new Options();
        options.set(CoreOptions.SORT_ENGINE, sortEngine);
        options.set(CoreOptions.SORT_SPILL_THRESHOLD, 2);
        MergeSorter spilling =
                new MergeSorter(new CoreOptions(options), keyType, valueType, ioManager);
        assertThatThrownBy(
                        () ->
                                spilling.mergeSort(
                                        runs,
                                        Comparator.comparingInt(o -> o.getInt(0)),
                                        null,
                                        new TestMergeFunctionWrapper()))
                .isSameAs(failure);
    }

    private static RecordReader<KeyValue> singleRowReader() {
        KeyValue row =
                new KeyValue().replace(GenericRow.of(1), 1L, RowKind.INSERT, GenericRow.of(1));
        return spy(new IteratorRecordReader<>(Collections.singletonList(row).iterator()));
    }

    private static SizedReaderSupplier<KeyValue> run(long size, RecordReader<KeyValue> reader)
            throws IOException {
        SizedReaderSupplier<KeyValue> supplier = mock(SizedReaderSupplier.class);
        when(supplier.estimateSize()).thenReturn(size);
        when(supplier.get()).thenReturn(reader);
        return supplier;
    }

    @TestTemplate
    public void testWithUserDefineSequence() throws Exception {
        innerTest(
                new FieldsComparator() {
                    @Override
                    public int[] compareFields() {
                        return new int[] {0};
                    }

                    @Override
                    public int compare(InternalRow o1, InternalRow o2) {
                        return Integer.compare(o1.getInt(0), o2.getInt(0));
                    }
                });
    }

    private void innerTest(FieldsComparator userDefinedSeqComparator) throws Exception {
        Comparator<KeyValue> comparator =
                Comparator.comparingInt((KeyValue o) -> o.key().getInt(0));
        if (userDefinedSeqComparator != null) {
            comparator =
                    comparator.thenComparing(
                            (o1, o2) -> userDefinedSeqComparator.compare(o1.value(), o2.value()));
        }
        comparator = comparator.thenComparingLong(KeyValue::sequenceNumber);

        List<SizedReaderSupplier<KeyValue>> readers = new ArrayList<>();
        Random rnd = new Random();
        List<KeyValue> expectedKvs = new ArrayList<>();
        Set<Long> distinctSeq = new HashSet<>();
        for (int i = 0; i < rnd.nextInt(20) + 3; i++) {
            List<KeyValue> kvs = new ArrayList<>();
            Set<Integer> distinctKeys = new HashSet<>();
            for (int j = 0; j < 100; j++) {
                while (true) {
                    int key = rnd.nextInt(1000);
                    if (distinctKeys.contains(key)) {
                        continue;
                    }

                    long seq = rnd.nextLong();
                    while (distinctSeq.contains(seq)) {
                        seq = rnd.nextLong();
                    }
                    distinctSeq.add(seq);
                    kvs.add(
                            new KeyValue()
                                    .replace(
                                            GenericRow.of(key),
                                            seq,
                                            RowKind.fromByteValue((byte) rnd.nextInt(4)),
                                            GenericRow.of(rnd.nextInt(1000)))
                                    .setLevel(rnd.nextInt(100)));
                    distinctKeys.add(key);
                    break;
                }
            }
            expectedKvs.addAll(kvs);
            kvs.sort(comparator);
            readers.add(
                    new SizedReaderSupplier<KeyValue>() {
                        @Override
                        public long estimateSize() {
                            return kvs.size();
                        }

                        @Override
                        public RecordReader<KeyValue> get() {
                            return new IteratorRecordReader<>(kvs.iterator());
                        }
                    });
        }

        expectedKvs.sort(comparator);

        TestMergeFunctionWrapper collectFunc = new TestMergeFunctionWrapper();
        List<KeyValue> all = new ArrayList<>();
        sorter.mergeSort(
                        readers,
                        Comparator.comparingInt(o -> o.getInt(0)),
                        userDefinedSeqComparator,
                        collectFunc)
                .forEachRemaining(all::addAll);

        assertThat(toString(all)).containsExactlyElementsOf(toString(expectedKvs));
    }

    private List<String> toString(List<KeyValue> kvs) {
        return kvs.stream().map(kv -> kv.toString(keyType, valueType)).collect(Collectors.toList());
    }

    private static class TestMergeFunctionWrapper implements MergeFunctionWrapper<List<KeyValue>> {

        private List<KeyValue> result;

        @Override
        public void reset() {
            result = new ArrayList<>();
        }

        @Override
        public void add(KeyValue kv) {
            result.add(kv);
        }

        @Nullable
        @Override
        public List<KeyValue> getResult() {
            return result;
        }
    }
}
