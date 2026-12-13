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

package org.apache.paimon.globalindex.sorted;

import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.fs.Path;
import org.apache.paimon.globalindex.GlobalIndexSingleColumnWriter;
import org.apache.paimon.globalindex.ResultEntry;
import org.apache.paimon.globalindex.rtree.RTreeIndexOptions;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.TableTestBase;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.table.source.TableRead;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.utils.IteratorRecordReader;
import org.apache.paimon.utils.Range;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.Closeable;
import java.nio.file.Files;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Queue;
import java.util.function.UnaryOperator;
import java.util.stream.Stream;

import static org.apache.paimon.geo.WkbTestUtils.point;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Tests for {@link SortedGlobalIndexWriter}. */
public class SortedGlobalIndexWriterTest extends TableTestBase {

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testBuildPreservesAllocatedPathsInCommit(boolean external) throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();
        Path firstRoot = new Path(table.location(), "external-a");
        Path secondRoot = new Path(table.location(), "external-b");
        if (external) {
            table =
                    table.copy(
                            Collections.singletonMap(
                                    "global-index.external-paths", firstRoot + "," + secondRoot));
        }
        Options options = new Options();
        options.setString("btree-index.records-per-range", "1");
        SortedGlobalIndexWriter writer =
                new SortedGlobalIndexWriter(table, "btree", options)
                        .withIndexFields(Collections.singletonList("f0"));
        List<CommitMessage> commits =
                writer.buildForSinglePartition(
                        new Range(0, 1),
                        null,
                        Arrays.<InternalRow>asList(GenericRow.of(10, 0L), GenericRow.of(20, 1L))
                                .iterator(),
                        1L);
        assertThat(commits).hasSize(2);
        List<Path> parents = new ArrayList<>();
        for (CommitMessage commit : commits) {
            List<IndexFileMeta> files =
                    ((CommitMessageImpl) commit).newFilesIncrement().newIndexFiles();
            assertThat(files).hasSize(1);
            IndexFileMeta file = files.get(0);
            Path path = table.store().pathFactory().globalIndexFileFactory().toPath(file);
            assertThat(table.fileIO().exists(path)).isTrue();
            assertThat(file.fileName())
                    .isEqualTo(path.getName())
                    .startsWith("btree-global-index-")
                    .endsWith(".index");
            assertThat(file.externalPath()).isEqualTo(external ? path.toString() : null);
            parents.add(path.getParent());
        }
        if (external) {
            assertThat(parents).containsExactlyInAnyOrder(firstRoot, secondRoot);
        } else {
            assertThat(parents).containsOnly(new Path(table.location(), "index"));
        }
    }

    @Test
    public void testFieldOptionsControlFileRotationAndBuildSettings() throws Exception {
        createTableDefault();
        Options options = new Options();
        options.setString(
                "fields.f0.index-options", "{\"records-per-range\":2,\"build.max-parallelism\":1}");
        SortedGlobalIndexWriter writer =
                new SortedGlobalIndexWriter(getTableDefault(), "btree", options)
                        .withIndexFields(Collections.singletonList("f0"));
        assertThat(writer.recordsPerRange()).isEqualTo(2);
        assertThat(writer.indexOptions().get(SortedIndexOptions.SORTED_INDEX_BUILD_MAX_PARALLELISM))
                .isEqualTo(1);
        try (SortedSingleColumnIndexWriter task = writer.createTaskWriter(new Range(0, 2))) {
            task.write(10, 0);
            task.write(20, 1);
            task.write(30, 2);
            assertThat(task.finish()).hasSize(2);
        }
        assertThat(options.get("btree-index.records-per-range")).isNull();
    }

    @Test
    public void testRTreeTaskWriterWritesOneFilePerShard() throws Exception {
        catalog.createTable(
                identifier(),
                Schema.newBuilder()
                        .column("geom", DataTypes.GEOMETRY())
                        .column("id", DataTypes.INT())
                        .build(),
                false);
        Options options = new Options();
        options.set(SortedIndexOptions.SORTED_INDEX_RECORDS_PER_FILE, 100L);
        assertThat(
                        new SortedGlobalIndexWriter(getTableDefault(), "rtree", options)
                                .withIndexFields(Collections.singletonList("geom"))
                                .targetRecordsPerFile())
                .isEqualTo(100L);
        options.set(SortedIndexOptions.SORTED_INDEX_BUILD_MAX_PARALLELISM, 8);
        options.setString(
                "fields.geom.index-options",
                "{\"sorted-index.records-per-file\":5,\"sorted-index.build.max-parallelism\":2}");
        SortedGlobalIndexWriter writer =
                new SortedGlobalIndexWriter(getTableDefault(), "rtree", options)
                        .withIndexFields(Collections.singletonList("geom"));
        assertThat(writer.targetRecordsPerFile()).isEqualTo(5);
        assertThat(writer.indexOptions().get(SortedIndexOptions.SORTED_INDEX_BUILD_MAX_PARALLELISM))
                .isEqualTo(2);

        try (SortedSingleColumnIndexWriter task = writer.createTaskWriter(new Range(0, 6))) {
            task.write(null, 0);
            task.write(GenericRow.of(null, 0.0, 0.0, 0.0, 0.0), 1);
            writer.keyExtractor()
                    .extract(
                            point(1, 1),
                            key -> {
                                for (long rowId = 2; rowId < 7; rowId++) {
                                    task.write(key, rowId);
                                }
                            });
            assertThat(task.finish())
                    .allSatisfy(entries -> assertThat(entries).hasSize(1))
                    .flatExtracting(entries -> entries)
                    .extracting(ResultEntry::rowCount)
                    .containsExactly(7L);
        }

        SortedGlobalIndexWriter defaultRTreeWriter =
                new SortedGlobalIndexWriter(getTableDefault(), "rtree")
                        .withIndexFields(Collections.singletonList("geom"));
        SortedGlobalIndexWriter defaultBTreeWriter =
                new SortedGlobalIndexWriter(getTableDefault(), "btree")
                        .withIndexFields(Collections.singletonList("id"));
        assertThat(defaultRTreeWriter.targetRecordsPerFile()).isEqualTo(25_000_000L);
        assertThat(defaultBTreeWriter.targetRecordsPerFile()).isEqualTo(25_000_000L);

        Options rtreeOptions = Options.fromMap(options.toMap());
        rtreeOptions.set(RTreeIndexOptions.RECORDS_PER_FILE, 2L);
        assertThat(
                        new SortedGlobalIndexWriter(getTableDefault(), "rtree", rtreeOptions)
                                .withIndexFields(Collections.singletonList("geom"))
                                .targetRecordsPerFile())
                .isEqualTo(2L);
        assertThat(
                        new SortedGlobalIndexWriter(getTableDefault(), "btree", rtreeOptions)
                                .withIndexFields(Collections.singletonList("id"))
                                .targetRecordsPerFile())
                .isEqualTo(100L);

        Options invalidOptions = new Options();
        invalidOptions.set(SortedIndexOptions.SORTED_INDEX_RECORDS_PER_FILE, 0L);
        SortedGlobalIndexWriter invalidWriter =
                new SortedGlobalIndexWriter(getTableDefault(), "rtree", invalidOptions)
                        .withIndexFields(Collections.singletonList("geom"));
        assertThatThrownBy(invalidWriter::targetRecordsPerFile)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("sorted-index.records-per-file");

        invalidOptions.set(SortedIndexOptions.SORTED_INDEX_RECORDS_PER_FILE, 100L);
        invalidOptions.set(RTreeIndexOptions.RECORDS_PER_FILE, 0L);
        invalidWriter.withIndexFields(Collections.singletonList("geom"));
        assertThatThrownBy(invalidWriter::targetRecordsPerFile)
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("rtree-index.records-per-file");
    }

    @Test
    public void testRTreeBuildScansSourceOnceAndRemovesStagingFile() throws Exception {
        catalog.createTable(
                identifier(),
                Schema.newBuilder().column("geom", DataTypes.GEOMETRY()).build(),
                false);
        FileStoreTable table = getTableDefault();
        SortedGlobalIndexWriter writer =
                new SortedGlobalIndexWriter(table, "rtree")
                        .withIndexFields(Collections.singletonList("geom"));
        List<InternalRow> rows = new ArrayList<>();
        rows.add(GenericRow.of(null, 0L));
        rows.add(GenericRow.of(point(Double.NaN, Double.NaN), 1L));
        for (long rowId = 2; rowId < 4096; rowId++) {
            rows.add(GenericRow.of(point(-rowId, rowId), rowId));
        }

        ReadBuilder readBuilder = mock(ReadBuilder.class);
        TableRead tableRead = mock(TableRead.class);
        List<Split> splits = Collections.singletonList(mock(Split.class));
        when(readBuilder.newRead()).thenReturn(tableRead);
        when(tableRead.createReader(splits))
                .thenAnswer(ignored -> new IteratorRecordReader<>(rows.iterator()));
        Range range = new Range(0, rows.size() - 1);
        RTreeIndexBuildTask task =
                RTreeIndexBuildTask.fromShards(
                                Collections.singletonMap(
                                        BinaryRow.EMPTY_ROW,
                                        Collections.singletonMap(range, splits)),
                                0)
                        .get(0);

        java.nio.file.Path spillDir = Files.createDirectory(tempPath.resolve("rtree-spill"));
        try (IOManager ioManager = IOManager.create(spillDir.toString())) {
            assertThat(task.build(readBuilder, writer, table.coreOptions(), ioManager, 0, 1L))
                    .hasSize(1);
            verify(tableRead).createReader(splits);
            try (Stream<java.nio.file.Path> files = Files.walk(spillDir)) {
                assertThat(files.filter(Files::isRegularFile)).isEmpty();
            }
        }
    }

    @Test
    public void testSingleColumnWriterRotationPreservesResultGroups() throws Exception {
        GlobalIndexSingleColumnWriter first = mock(GlobalIndexSingleColumnWriter.class);
        GlobalIndexSingleColumnWriter second = mock(GlobalIndexSingleColumnWriter.class);
        when(first.finish(2))
                .thenReturn(
                        Collections.singletonList(
                                new ResultEntry("memory://test/index-1", 2, null)));
        when(second.finish(1))
                .thenReturn(
                        Collections.singletonList(
                                new ResultEntry("memory://test/index-2", 1, null)));
        Queue<GlobalIndexSingleColumnWriter> writers =
                new ArrayDeque<>(Arrays.asList(first, second));
        SortedSingleColumnIndexWriter rotatingWriter =
                new SortedSingleColumnIndexWriter(2, writers::remove, UnaryOperator.identity());

        rotatingWriter.write(10, 0);
        rotatingWriter.write(20, 1);
        rotatingWriter.write(30, 2);
        List<List<ResultEntry>> results = rotatingWriter.finish();

        verify(first).write(10, 0);
        verify(first).write(20, 1);
        verify(second).write(30, 2);
        assertThat(results).hasSize(2);
        assertThat(results.get(0))
                .extracting(ResultEntry::filePath)
                .containsExactly("memory://test/index-1");
        assertThat(results.get(1))
                .extracting(ResultEntry::filePath)
                .containsExactly("memory://test/index-2");
    }

    @Test
    public void testSingleColumnWriterPreservesSourceRowCount() throws Exception {
        GlobalIndexSingleColumnWriter writer = mock(GlobalIndexSingleColumnWriter.class);
        when(writer.finish(5))
                .thenReturn(
                        Collections.singletonList(new ResultEntry("memory://test/index", 5, null)));
        SortedSingleColumnIndexWriter taskWriter =
                SortedSingleColumnIndexWriter.forSourceRowCount(
                        5, writer, UnaryOperator.identity());

        taskWriter.write(10, 0);
        taskWriter.write(20, 0);
        List<List<ResultEntry>> results = taskWriter.finish();

        verify(writer).finish(5);
        assertThat(results).hasSize(1);
        assertThat(results.get(0)).extracting(ResultEntry::rowCount).containsExactly(5L);
    }

    @Test
    public void testSingleColumnWriterPreservesSourceRangeWithoutEntries() {
        GlobalIndexSingleColumnWriter writer = mock(GlobalIndexSingleColumnWriter.class);
        when(writer.finish(3))
                .thenReturn(
                        Collections.singletonList(new ResultEntry("memory://test/index", 3, null)));
        SortedSingleColumnIndexWriter taskWriter =
                SortedSingleColumnIndexWriter.forSourceRowCount(
                        3, writer, UnaryOperator.identity());

        List<List<ResultEntry>> results = taskWriter.finish();

        verify(writer).finish(3);
        assertThat(results).hasSize(1);
        assertThat(results.get(0)).extracting(ResultEntry::rowCount).containsExactly(3L);
    }

    @Test
    public void testSingleColumnWriterClosesActiveWriter() throws Exception {
        GlobalIndexSingleColumnWriter activeWriter =
                mock(
                        GlobalIndexSingleColumnWriter.class,
                        org.mockito.Mockito.withSettings().extraInterfaces(Closeable.class));
        SortedSingleColumnIndexWriter rotatingWriter =
                new SortedSingleColumnIndexWriter(2, () -> activeWriter, UnaryOperator.identity());
        rotatingWriter.write(10, 0);

        assertThat(rotatingWriter).isInstanceOf(AutoCloseable.class);
        ((AutoCloseable) rotatingWriter).close();

        verify((Closeable) activeWriter).close();
    }

    @Test
    public void testBuildForSinglePartitionClosesWriterAfterFailure() throws Exception {
        createTableDefault();
        GlobalIndexSingleColumnWriter activeWriter =
                mock(
                        GlobalIndexSingleColumnWriter.class,
                        org.mockito.Mockito.withSettings().extraInterfaces(Closeable.class));
        org.mockito.Mockito.doThrow(new RuntimeException("write failed"))
                .when(activeWriter)
                .write(10, 0);
        SortedGlobalIndexWriter writer =
                new SortedGlobalIndexWriter(getTableDefault(), "btree") {
                    @Override
                    public GlobalIndexSingleColumnWriter createWriter() {
                        return activeWriter;
                    }
                };
        writer.withIndexFields(Collections.singletonList("f0"));

        assertThatThrownBy(
                        () ->
                                writer.buildForSinglePartition(
                                        new Range(0, 0),
                                        null,
                                        Collections.<InternalRow>singletonList(
                                                        GenericRow.of(10, 0L))
                                                .iterator(),
                                        1L))
                .isInstanceOf(RuntimeException.class)
                .hasMessage("write failed");

        verify((Closeable) activeWriter).close();
    }

    @Override
    public Schema schemaDefault() {
        return Schema.newBuilder().column("f0", DataTypes.INT()).build();
    }
}
