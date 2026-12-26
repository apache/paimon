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

package org.apache.paimon.flink.source;

import org.apache.paimon.KeyValue;
import org.apache.paimon.catalog.TableQueryAuthResult;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.flink.source.FileStoreSourceReaderTest.DummyMetricGroup;
import org.apache.paimon.flink.source.metrics.FileStoreSourceReaderMetrics;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.metrics.MetricRegistry;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.FileSystemSchemaManager;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.table.source.QueryAuthSplit;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.table.source.TableRead;
import org.apache.paimon.utils.RecordWriter;

import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.connector.base.source.reader.RecordsWithSplitIds;
import org.apache.flink.connector.base.source.reader.splitreader.SplitsAddition;
import org.apache.flink.connector.base.source.reader.splitreader.SplitsChange;
import org.apache.flink.connector.file.src.reader.BulkFormat;
import org.apache.flink.connector.file.src.reader.BulkFormat.RecordIterator;
import org.apache.flink.connector.file.src.util.RecordAndPosition;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.types.logical.BigIntType;
import org.apache.flink.table.types.logical.IntType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.types.RowKind;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.OptionalLong;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.paimon.flink.LogicalTypeConversion.toDataType;
import static org.apache.paimon.flink.source.FileStoreSourceSplitSerializerTest.newFile;
import static org.apache.paimon.flink.source.FileStoreSourceSplitSerializerTest.newSourceSplit;
import static org.apache.paimon.mergetree.compact.MergeTreeCompactManagerTest.row;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Test for {@link FileStoreSourceSplitReader}. */
public class FileStoreSourceSplitReaderTest {

    @TempDir java.nio.file.Path tempDir;

    @BeforeEach
    public void beforeEach() throws Exception {
        SchemaManager schemaManager =
                new FileSystemSchemaManager(LocalFileIO.create(), new Path(tempDir.toUri()));
        schemaManager.createTable(
                new Schema(
                        toDataType(
                                        new RowType(
                                                Arrays.asList(
                                                        new RowType.RowField("k", new BigIntType()),
                                                        new RowType.RowField("v", new BigIntType()),
                                                        new RowType.RowField(
                                                                "default", new IntType()))))
                                .getFields(),
                        Collections.singletonList("default"),
                        Arrays.asList("k", "default"),
                        Collections.emptyMap(),
                        null));
    }

    @Test
    public void testPrimaryKey() throws Exception {
        innerTestOnce(0);
    }

    @Test
    public void testPrimaryKeySkip() throws Exception {
        innerTestOnce(4);
    }

    @Test
    public void testSplitReaderWakeupAble() throws Exception {
        TestChangelogDataReadWrite rw = new TestChangelogDataReadWrite(tempDir.toString());
        FileStoreSourceSplitReader reader = createReader(rw.createReadWithKey(), null);

        List<Tuple2<Long, Long>> input = kvs();
        List<DataFileMeta> files = rw.writeFiles(row(1), 0, input);

        assignSplit(reader, newSourceSplit("id1", row(1), 0, files, 0));
        RecordsWithSplitIds<RecordIterator<RowData>> heldBatch = reader.fetch();

        try {
            Thread thread =
                    new Thread(
                            () -> {
                                try {
                                    // block on object pool
                                    reader.fetch();
                                } catch (Exception e) {
                                    throw new RuntimeException(e);
                                }
                            });
            thread.start();
            thread.join(20000);
            assertThat(thread.isAlive()).isTrue();
            reader.wakeUp();
            thread.join(15000);
            assertThat(thread.isAlive()).isFalse();
        } finally {
            heldBatch.recycle();
            reader.close();
        }
    }

    @Test
    public void testWrappedSplitReportsTheFileCreationTimeOfTheSplitItWraps() throws Exception {
        TestChangelogDataReadWrite rw = new TestChangelogDataReadWrite(tempDir.toString());
        List<DataFileMeta> files = rw.writeFiles(row(1), 0, kvs());

        FileStoreSourceSplit split = newSourceSplit("id1", row(1), 0, files);
        FileStoreSourceSplit wrapped =
                new FileStoreSourceSplit(
                        "id1",
                        new QueryAuthSplit(split.split(), new TableQueryAuthResult(null, null)));

        long plain = readAndReportFileCreationTime(rw.createReadWithKey(), split);
        long authorized = readAndReportFileCreationTime(rw.createReadWithKey(), wrapped);

        assertThat(plain).isNotEqualTo(FileStoreSourceReaderMetrics.UNDEFINED);
        assertThat(authorized).isEqualTo(plain);
    }

    private long readAndReportFileCreationTime(TableRead tableRead, FileStoreSourceSplit split)
            throws Exception {
        FileStoreSourceReaderMetrics metrics =
                new FileStoreSourceReaderMetrics(new DummyMetricGroup());
        FileStoreSourceSplitReader reader = createReader(tableRead, null, metrics);
        try {
            assignSplit(reader, split);
            readRecords(reader.fetch(), split.splitId(), 0);
            assertThat(reader.fetch().finishedSplits())
                    .isEqualTo(Collections.singleton(split.splitId()));
        } finally {
            reader.close();
        }
        return metrics.getLatestFileCreationTime();
    }

    private FileStoreSourceSplitReader createReader(TableRead tableRead, @Nullable Long limit) {
        return createReader(
                tableRead, limit, new FileStoreSourceReaderMetrics(new DummyMetricGroup()));
    }

    private FileStoreSourceSplitReader createReader(
            TableRead tableRead, @Nullable Long limit, FileStoreSourceReaderMetrics metrics) {
        return new FileStoreSourceSplitReader(
                tableRead,
                limit == null ? null : new RecordLimiter(limit),
                metrics,
                FileStoreSourceReaderTest.READ_TYPE,
                false);
    }

    private void innerTestOnce(int skip) throws Exception {
        TestChangelogDataReadWrite rw = new TestChangelogDataReadWrite(tempDir.toString());
        FileStoreSourceSplitReader reader = createReader(rw.createReadWithKey(), null);

        List<Tuple2<Long, Long>> input = kvs();
        List<DataFileMeta> files = rw.writeFiles(row(1), 0, input);

        assignSplit(reader, newSourceSplit("id1", row(1), 0, files, skip));

        RecordsWithSplitIds<RecordIterator<RowData>> records = reader.fetch();

        List<Tuple2<RowKind, Long>> expected =
                input.stream()
                        .map(t -> new Tuple2<>(RowKind.INSERT, t.f1))
                        .collect(Collectors.toList());

        List<Tuple2<RowKind, Long>> result = readRecords(records, "id1", skip);
        assertThat(result).isEqualTo(expected.subList(skip, expected.size()));

        records = reader.fetch();
        assertRecords(records, "id1", "id1", 0, null);

        reader.close();
    }

    @Test
    public void testPrimaryKeyWithDelete() throws Exception {
        TestChangelogDataReadWrite rw = new TestChangelogDataReadWrite(tempDir.toString());
        FileStoreSourceSplitReader reader = createReader(rw.createReadWithKey(), null);

        List<Tuple2<Long, Long>> input = kvs();
        RecordWriter<KeyValue> writer = rw.createMergeTreeWriter(row(1), 0);
        for (Tuple2<Long, Long> tuple2 : input) {
            writer.write(
                    new KeyValue()
                            .replace(
                                    GenericRow.of(tuple2.f0),
                                    org.apache.paimon.types.RowKind.INSERT,
                                    GenericRow.of(tuple2.f1)));
        }
        writer.write(
                new KeyValue()
                        .replace(
                                GenericRow.of(222L),
                                org.apache.paimon.types.RowKind.DELETE,
                                GenericRow.of(333L)));
        List<DataFileMeta> files = writer.prepareCommit(true).newFilesIncrement().newFiles();
        writer.close();

        assignSplit(reader, newSourceSplit("id1", row(1), 0, files, true));
        RecordsWithSplitIds<BulkFormat.RecordIterator<RowData>> records = reader.fetch();

        List<Tuple2<RowKind, Long>> expected =
                input.stream()
                        .map(t -> new Tuple2<>(RowKind.INSERT, t.f1))
                        .collect(Collectors.toList());
        expected.add(new Tuple2<>(RowKind.DELETE, 333L));

        List<Tuple2<RowKind, Long>> result = readRecords(records, "id1", 0);
        assertThat(result).isEqualTo(expected);

        records = reader.fetch();
        assertRecords(records, "id1", "id1", 0, null);

        reader.close();
    }

    @Test
    public void testMultipleBatchInSplit() throws Exception {
        TestChangelogDataReadWrite rw = new TestChangelogDataReadWrite(tempDir.toString());
        FileStoreSourceSplitReader reader = createReader(rw.createReadWithKey(), null);

        List<Tuple2<Long, Long>> input1 = kvs();
        List<DataFileMeta> files = rw.writeFiles(row(1), 0, input1);

        List<Tuple2<Long, Long>> input2 = kvs(6);
        List<DataFileMeta> files2 = rw.writeFiles(row(1), 0, input2);
        files.addAll(files2);

        assignSplit(reader, newSourceSplit("id1", row(1), 0, files));

        RecordsWithSplitIds<BulkFormat.RecordIterator<RowData>> records = reader.fetch();
        assertRecords(
                records,
                null,
                "id1",
                0,
                input1.stream().map(t -> t.f1).collect(Collectors.toList()));

        records = reader.fetch();
        assertRecords(
                records,
                null,
                "id1",
                6,
                input2.stream().map(t -> t.f1).collect(Collectors.toList()));

        records = reader.fetch();
        assertRecords(records, "id1", "id1", 0, null);

        reader.close();
    }

    @Test
    public void testRestore() throws Exception {
        TestChangelogDataReadWrite rw = new TestChangelogDataReadWrite(tempDir.toString());
        FileStoreSourceSplitReader reader = createReader(rw.createReadWithKey(), null);

        List<Tuple2<Long, Long>> input = kvs();
        List<DataFileMeta> files = rw.writeFiles(row(1), 0, input);

        assignSplit(reader, newSourceSplit("id1", row(1), 0, files, 3));

        RecordsWithSplitIds<BulkFormat.RecordIterator<RowData>> records = reader.fetch();
        assertRecords(
                records,
                null,
                "id1",
                3,
                input.subList(3, input.size()).stream()
                        .map(t -> t.f1)
                        .collect(Collectors.toList()));

        records = reader.fetch();
        assertRecords(records, "id1", "id1", 0, null);

        reader.close();
    }

    @Test
    public void testRestoreMultipleBatchInSplit() throws Exception {
        TestChangelogDataReadWrite rw = new TestChangelogDataReadWrite(tempDir.toString());
        FileStoreSourceSplitReader reader = createReader(rw.createReadWithKey(), null);

        List<Tuple2<Long, Long>> input1 = kvs();
        List<DataFileMeta> files = rw.writeFiles(row(1), 0, input1);

        List<Tuple2<Long, Long>> input2 = kvs(6);
        List<DataFileMeta> files2 = rw.writeFiles(row(1), 0, input2);
        files.addAll(files2);

        assignSplit(reader, newSourceSplit("id1", row(1), 0, files, 7));

        RecordsWithSplitIds<BulkFormat.RecordIterator<RowData>> records = reader.fetch();
        assertRecords(
                records,
                null,
                "id1",
                7,
                Stream.concat(input1.stream(), input2.stream())
                        .skip(7)
                        .map(t -> t.f1)
                        .collect(Collectors.toList()));

        records = reader.fetch();
        assertRecords(records, "id1", "id1", 0, null);

        reader.close();
    }

    @Test
    public void testMultipleSplits() throws Exception {
        TestChangelogDataReadWrite rw = new TestChangelogDataReadWrite(tempDir.toString());
        FileStoreSourceSplitReader reader = createReader(rw.createReadWithKey(), null);

        List<Tuple2<Long, Long>> input1 = kvs();
        List<DataFileMeta> files1 = rw.writeFiles(row(1), 0, input1);
        assignSplit(reader, newSourceSplit("id1", row(1), 0, files1));

        List<Tuple2<Long, Long>> input2 = kvs();
        List<DataFileMeta> files2 = rw.writeFiles(row(2), 1, input2);
        assignSplit(reader, newSourceSplit("id2", row(2), 1, files2));

        RecordsWithSplitIds<BulkFormat.RecordIterator<RowData>> records = reader.fetch();
        assertRecords(
                records,
                null,
                "id1",
                0,
                input1.stream().map(t -> t.f1).collect(Collectors.toList()));

        records = reader.fetch();
        assertRecords(records, "id1", "id1", 0, null);

        records = reader.fetch();
        assertRecords(
                records,
                null,
                "id2",
                0,
                input2.stream().map(t -> t.f1).collect(Collectors.toList()));

        records = reader.fetch();
        assertRecords(records, "id2", "id2", 0, null);

        reader.close();
    }

    @Test
    public void testNoSplit() throws Exception {
        TestChangelogDataReadWrite rw = new TestChangelogDataReadWrite(tempDir.toString());
        FileStoreSourceSplitReader reader = createReader(rw.createReadWithKey(), null);
        assertThatThrownBy(reader::fetch).hasMessageContaining("no split remaining");
        reader.close();
    }

    @Test
    public void testRecycleIteratorWhenReleaseBatchFails() throws Exception {
        FileStoreSourceSplitReader reader =
                createReader(
                        new TestingTableRead(
                                new SingleBatchRecordReader(new FailingReleaseIterator())),
                        null);
        try {
            assignSplit(reader, new FileStoreSourceSplit("id1", new TestingSplit()));

            RecordsWithSplitIds<RecordIterator<RowData>> records = reader.fetch();
            assertThatThrownBy(records::recycle).hasMessageContaining("release failed");

            RecordsWithSplitIds<RecordIterator<RowData>> finishedRecords =
                    fetchWithoutWaitingForPool(reader);
            assertThat(finishedRecords.finishedSplits()).isEqualTo(Collections.singleton("id1"));
        } finally {
            reader.close();
        }
    }

    @Test
    public void testCloseReleasesCurrentFirstBatch() throws Exception {
        TrackingRecordIterator iterator = new TrackingRecordIterator();
        FileStoreSourceSplitReader reader =
                createReader(new TestingTableRead(new SingleBatchRecordReader(iterator)), null);
        try {
            assignSplit(reader, new FileStoreSourceSplit("id1", new TestingSplit(), 1));
            reader.wakeUp();

            RecordsWithSplitIds<RecordIterator<RowData>> records = reader.fetch();
            assertThat(records.finishedSplits()).isEmpty();
            assertThat(records.nextSplit()).isNull();
        } finally {
            reader.close();
        }
        assertThat(iterator.released()).isTrue();
    }

    @Test
    public void testCloseReleasesPartlyEmittedBudgetedBatch() throws Exception {
        TrackingRecordIterator iterator = new TrackingRecordIterator(2);
        FileStoreSourceSplitReader reader =
                new FileStoreSourceSplitReader(
                        new TestingTableRead(new SingleBatchRecordReader(iterator)),
                        null,
                        new FileStoreSourceReaderMetrics(
                                new FileStoreSourceReaderTest.DummyMetricGroup()),
                        FileStoreSourceReaderTest.READ_TYPE,
                        false,
                        1);
        assignSplit(reader, new FileStoreSourceSplit("s", new TestingSplit()));
        RecordsWithSplitIds<RecordIterator<RowData>> records = reader.fetch();
        records.nextSplit();
        assertThat(records.nextRecordFromSplit().next()).isNotNull();
        assertThat(iterator.released()).isFalse();
        reader.close();
        assertThat(iterator.released()).isTrue();
        records.recycle();
        assertThat(iterator.releaseCount).isEqualTo(1);
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 2, 8})
    public void testLimitWithEmissionBudget(int budget) throws Exception {
        TrackingRecordIterator iterator = new TrackingRecordIterator(3);
        try (FileStoreSourceSplitReader reader =
                new FileStoreSourceSplitReader(
                        new TestingTableRead(new SingleBatchRecordReader(iterator)),
                        RecordLimiter.create(2L),
                        new FileStoreSourceReaderMetrics(
                                new FileStoreSourceReaderTest.DummyMetricGroup()),
                        FileStoreSourceReaderTest.READ_TYPE,
                        false,
                        budget)) {
            assignSplit(reader, new FileStoreSourceSplit("s", new TestingSplit()));
            RecordsWithSplitIds<RecordIterator<RowData>> records = reader.fetch();
            records.nextSplit();
            int emitted = 0;
            RecordIterator<RowData> view;
            while ((view = records.nextRecordFromSplit()) != null) {
                RecordAndPosition<RowData> record;
                while ((record = view.next()) != null) {
                    emitted++;
                    assertThat(record.getRecordSkipCount()).isEqualTo(emitted);
                }
            }
            assertThat(emitted).isEqualTo(2);
            assertThat(iterator.remaining).isEqualTo(1);
            records.recycle();
            assertThat(reader.fetch().finishedSplits()).containsExactly("s");
        }
        assertThat(iterator.releaseCount).isEqualTo(1);
    }

    @Test
    public void testLimit() throws Exception {
        TestChangelogDataReadWrite rw = new TestChangelogDataReadWrite(tempDir.toString());
        FileStoreSourceSplitReader reader = createReader(rw.createReadWithKey(), 2L);

        List<Tuple2<Long, Long>> input = kvs();
        List<DataFileMeta> files = rw.writeFiles(row(1), 0, input);

        assignSplit(reader, newSourceSplit("id1", row(1), 0, files, 0));

        RecordsWithSplitIds<BulkFormat.RecordIterator<RowData>> records = reader.fetch();

        List<Tuple2<RowKind, Long>> expected =
                input.stream()
                        .map(t -> new Tuple2<>(RowKind.INSERT, t.f1))
                        .collect(Collectors.toList());

        List<Tuple2<RowKind, Long>> result = readRecords(records, "id1", 0);
        assertThat(result).isEqualTo(expected.subList(0, 2));

        records = reader.fetch();
        assertRecords(records, "id1", null, 0, Collections.emptyList());

        // test limit without opening reader
        // create a new fake new file, throw exception if open it
        assignSplit(
                reader, newSourceSplit("id2", row(1), 0, Collections.singletonList(newFile(0)), 0));
        records = reader.fetch();
        assertRecords(records, "id2", null, 0, null);

        reader.close();
    }

    @Test
    public void testPauseOrResumeSplits() throws Exception {
        TestChangelogDataReadWrite rw = new TestChangelogDataReadWrite(tempDir.toString());
        FileStoreSourceSplitReader reader = createReader(rw.createReadWithKey(), null);

        List<Tuple2<Long, Long>> input1 = kvs();
        List<DataFileMeta> files = rw.writeFiles(row(1), 0, input1);

        List<Tuple2<Long, Long>> input2 = kvs(6);
        List<DataFileMeta> files2 = rw.writeFiles(row(1), 0, input2);
        files.addAll(files2);

        FileStoreSourceSplit split1 = newSourceSplit("id1", row(1), 0, files);
        assignSplit(reader, split1);

        RecordsWithSplitIds<BulkFormat.RecordIterator<RowData>> records = reader.fetch();
        assertRecords(
                records,
                null,
                "id1",
                0,
                input1.stream().map(t -> t.f1).collect(Collectors.toList()));

        // pause split1
        reader.pauseOrResumeSplits(Collections.singletonList(split1), Collections.emptyList());
        records = reader.fetch();
        assertRecords(records, null, null, 0, Collections.emptyList());

        // assign next split
        List<Tuple2<Long, Long>> input3 = kvs(12);
        List<DataFileMeta> files3 = rw.writeFiles(row(1), 0, input3);
        FileStoreSourceSplit split2 = newSourceSplit("id2", row(1), 0, files3);
        assignSplit(reader, split2);

        records = reader.fetch();
        assertRecords(records, null, null, 0, Collections.emptyList());

        // resume split1
        reader.pauseOrResumeSplits(Collections.emptyList(), Collections.singletonList(split1));
        records = reader.fetch();
        assertRecords(
                records,
                null,
                "id1",
                6,
                input2.stream().map(t -> t.f1).collect(Collectors.toList()));

        records = reader.fetch();
        assertRecords(records, "id1", "id1", 0, null);

        // fetch split2
        records = reader.fetch();
        assertRecords(
                records,
                null,
                "id2",
                0,
                input3.stream().map(t -> t.f1).collect(Collectors.toList()));
        records = reader.fetch();
        assertRecords(records, "id2", "id2", 0, null);

        reader.close();
    }

    private void assertRecords(
            RecordsWithSplitIds<BulkFormat.RecordIterator<RowData>> records,
            String finishedSplit,
            String nextSplit,
            long startRecordSkipCount,
            List<Long> expected) {
        if (finishedSplit != null) {
            assertThat(records.finishedSplits()).isEqualTo(Collections.singleton(finishedSplit));
            return;
        }

        List<Tuple2<RowKind, Long>> result = readRecords(records, nextSplit, startRecordSkipCount);
        assertThat(result.stream().map(t -> t.f1).collect(Collectors.toList())).isEqualTo(expected);
    }

    private List<Tuple2<RowKind, Long>> readRecords(
            RecordsWithSplitIds<RecordIterator<RowData>> records,
            String nextSplit,
            long startRecordSkipCount) {
        assertThat(records.finishedSplits()).isEmpty();
        assertThat(records.nextSplit()).isEqualTo(nextSplit);
        List<Tuple2<RowKind, Long>> result = new ArrayList<>();
        RecordIterator<RowData> iterator;
        while ((iterator = records.nextRecordFromSplit()) != null) {
            RecordAndPosition<RowData> record;
            while ((record = iterator.next()) != null) {
                result.add(
                        new Tuple2<>(
                                record.getRecord().getRowKind(), record.getRecord().getLong(0)));
                assertThat(record.getRecordSkipCount()).isEqualTo(++startRecordSkipCount);
            }
        }
        records.recycle();
        return result;
    }

    private List<Tuple2<Long, Long>> kvs() {
        return kvs(0);
    }

    private List<Tuple2<Long, Long>> kvs(long keyBase) {
        List<Tuple2<Long, Long>> kvs = new ArrayList<>();
        kvs.add(new Tuple2<>(keyBase + 1L, 1L));
        kvs.add(new Tuple2<>(keyBase + 2L, 2L));
        kvs.add(new Tuple2<>(keyBase + 3L, 2L));
        kvs.add(new Tuple2<>(keyBase + 4L, -1L));
        kvs.add(new Tuple2<>(keyBase + 5L, 1L));
        kvs.add(new Tuple2<>(keyBase + 6L, -2L));
        return kvs;
    }

    private void assignSplit(FileStoreSourceSplitReader reader, FileStoreSourceSplit split) {
        SplitsChange<FileStoreSourceSplit> splitsChange =
                new SplitsAddition<>(Collections.singletonList(split));
        reader.handleSplitsChanges(splitsChange);
    }

    private RecordsWithSplitIds<RecordIterator<RowData>> fetchWithoutWaitingForPool(
            FileStoreSourceSplitReader reader) throws Exception {
        ExecutorService executorService = Executors.newSingleThreadExecutor();
        Future<RecordsWithSplitIds<RecordIterator<RowData>>> future =
                executorService.submit(reader::fetch);
        try {
            return future.get(5, TimeUnit.SECONDS);
        } catch (TimeoutException e) {
            reader.wakeUp();
            future.get(5, TimeUnit.SECONDS);
            throw new AssertionError("Timed out waiting for split reader fetch.", e);
        } finally {
            executorService.shutdownNow();
        }
    }

    private static class TestingTableRead implements TableRead {

        private final RecordReader<InternalRow> recordReader;

        private TestingTableRead(RecordReader<InternalRow> recordReader) {
            this.recordReader = recordReader;
        }

        @Override
        public TableRead withMetricRegistry(MetricRegistry registry) {
            return this;
        }

        @Override
        public TableRead executeFilter() {
            return this;
        }

        @Override
        public TableRead withIOManager(IOManager ioManager) {
            return this;
        }

        @Override
        public RecordReader<InternalRow> createReader(Split split) {
            return recordReader;
        }
    }

    private static class SingleBatchRecordReader implements RecordReader<InternalRow> {

        private final RecordReader.RecordIterator<InternalRow> iterator;
        private boolean returned;

        private SingleBatchRecordReader(RecordReader.RecordIterator<InternalRow> iterator) {
            this.iterator = iterator;
        }

        @Nullable
        @Override
        public RecordReader.RecordIterator<InternalRow> readBatch() {
            if (returned) {
                return null;
            }

            returned = true;
            return iterator;
        }

        @Override
        public void close() {}
    }

    private static class FailingReleaseIterator
            implements RecordReader.RecordIterator<InternalRow> {

        @Nullable
        @Override
        public InternalRow next() {
            return null;
        }

        @Override
        public void releaseBatch() {
            throw new RuntimeException("release failed");
        }
    }

    private static class TrackingRecordIterator
            implements RecordReader.RecordIterator<InternalRow> {

        private int remaining;
        private boolean released;
        private int releaseCount;

        private TrackingRecordIterator() {
            this(1);
        }

        private TrackingRecordIterator(int rows) {
            remaining = rows;
        }

        @Nullable
        @Override
        public InternalRow next() {
            if (remaining == 0) {
                return null;
            }

            remaining--;
            return GenericRow.of(1L);
        }

        @Override
        public void releaseBatch() {
            released = true;
            releaseCount++;
        }

        private boolean released() {
            return released;
        }
    }

    private static class TestingSplit implements Split {

        @Override
        public long rowCount() {
            return 0;
        }

        @Override
        public OptionalLong mergedRowCount() {
            return OptionalLong.empty();
        }
    }
}
