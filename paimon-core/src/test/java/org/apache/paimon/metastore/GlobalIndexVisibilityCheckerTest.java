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

package org.apache.paimon.metastore;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.FileStore;
import org.apache.paimon.Snapshot;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.globalindex.CentroidIndexMeta;
import org.apache.paimon.globalindex.ResultEntry;
import org.apache.paimon.index.DataEvolutionIndexSourceMeta;
import org.apache.paimon.index.GlobalIndexMeta;
import org.apache.paimon.index.IndexFileHandler;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.manifest.FileSource;
import org.apache.paimon.manifest.IndexManifestEntry;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.options.Options;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.CommitCallback;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.DeletionFile;
import org.apache.paimon.table.source.InnerTableRead;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.table.source.snapshot.SnapshotReader;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.Filter;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.SnapshotManager;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentMatchers;

import java.io.IOException;
import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.RETURNS_SELF;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/** Visibility checks for global index generations. */
class GlobalIndexVisibilityCheckerTest {

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void addedCentroidBitmapFieldsPreserveCoverage(boolean centroid) {
        Map<Snapshot, List<IndexManifestEntry>> entries = new HashMap<>();
        FileStoreTable table = mockTable(entries);
        Snapshot beforeCoverage = snapshot(entries, index(0, 9, centroid, 2));
        GlobalIndexVisibilityChecker checker =
                GlobalIndexVisibilityChecker.create(
                        table, beforeCoverage, Collections.singletonList(appendedRows()));
        assertThat(checker.noNeedToWait()).isFalse();
        assertThat(checker.visibleIn(beforeCoverage)).isFalse();

        assertThat(checker.visibleIn(snapshot(entries, index(0, 20, centroid, 2)))).isTrue();
        assertThat(checker.visibleIn(snapshot(entries, index(0, 20, centroid, 2, 3))))
                .isEqualTo(centroid);
        assertThat(checker.visibleIn(snapshot(entries, index(0, 20, centroid, 3)))).isFalse();
        assertThat(checker.visibleIn(snapshot(entries, index(0, 19, centroid, 2, 3)))).isFalse();
    }

    @Test
    void centroidFieldIndexTypesArePartOfTheCoverageDefinition() {
        Map<Snapshot, List<IndexManifestEntry>> entries = new HashMap<>();
        FileStoreTable table = mockTable(entries);
        Snapshot before = snapshot(entries, typedRouter(0, 9, 2, "full-text"));
        GlobalIndexVisibilityChecker checker =
                GlobalIndexVisibilityChecker.create(
                        table, before, Collections.singletonList(appendedRows()));
        assertThat(checker.visibleIn(snapshot(entries, index(0, 20, true, 2)))).isFalse();
        assertThat(checker.visibleIn(snapshot(entries, typedRouter(0, 20, 2, "full-text"))))
                .isTrue();

        Snapshot bitmap = snapshot(entries, typedRouter(0, 9, 2, "bitmap"));
        GlobalIndexVisibilityChecker bitmapChecker =
                GlobalIndexVisibilityChecker.create(
                        table, bitmap, Collections.singletonList(appendedRows()));
        assertThat(bitmapChecker.visibleIn(snapshot(entries, index(0, 20, true, 2)))).isTrue();
        assertThat(bitmapChecker.visibleIn(snapshot(entries, typedRouter(0, 20, 2, "full-text"))))
                .isFalse();

        // A populated range gets the type from its scalar file, in either manifest order.
        byte[] text =
                CentroidIndexMeta.fullTextIndex(new ResultEntry("text", 1, null), 2, 0, 21).meta();
        IndexManifestEntry scalar =
                new IndexManifestEntry(
                        FileKind.ADD,
                        BinaryRow.EMPTY_ROW,
                        0,
                        new IndexFileMeta(
                                "ivf-flat",
                                "text",
                                100,
                                1,
                                new GlobalIndexMeta(0, 20, 1, new int[] {2}, text),
                                null));
        assertThat(checker.visibleIn(snapshot(entries, scalar, index(0, 20, true, 2)))).isTrue();
        assertThat(bitmapChecker.visibleIn(snapshot(entries, index(0, 20, true, 2), scalar)))
                .isFalse();
    }

    @Test
    void rechecksSnapshotNumberReusedAfterRollback() {
        Map<Snapshot, List<IndexManifestEntry>> entries = new HashMap<>();
        Snapshot beforeCoverage = snapshot(entries, index(0, 9, false, 2));
        Snapshot afterRollbackAndBuild = snapshot(entries, index(0, 20, false, 2));
        when(beforeCoverage.id()).thenReturn(3L);
        when(afterRollbackAndBuild.id()).thenReturn(3L);

        FileStoreTable table = mockTable(entries);
        Options options = new Options();
        options.set(CoreOptions.DATA_EVOLUTION_ENABLED, true);
        options.set(CoreOptions.VISIBILITY_CALLBACK_CHECK_INTERVAL, Duration.ofMillis(1));
        options.set(CoreOptions.VISIBILITY_CALLBACK_TIMEOUT, Duration.ofSeconds(2));
        when(table.coreOptions()).thenReturn(new CoreOptions(options));
        SnapshotManager snapshots = mock(SnapshotManager.class);
        when(table.snapshotManager()).thenReturn(snapshots);
        when(snapshots.latestSnapshot()).thenReturn(beforeCoverage, afterRollbackAndBuild);

        new VisibilityWaitCallback(table)
                .call(
                        new CommitCallback.Context(
                                Collections.emptyList(),
                                Collections.singletonList(appendedRows()),
                                Collections.emptyList(),
                                beforeCoverage,
                                BatchWriteBuilder.COMMIT_IDENTIFIER));
    }

    @Test
    void unreadableRowsDoNotCountAsDeleted() throws IOException {
        Map<Snapshot, List<IndexManifestEntry>> entries = new HashMap<>();
        Snapshot append = snapshot(entries, index(0, 9, false, 2));
        Snapshot latest = snapshot(entries, index(0, 9, false, 2));
        when(append.id()).thenReturn(3L);
        when(latest.id()).thenReturn(4L);
        FileStoreTable table = mockTable(entries);
        Options options = new Options();
        options.set(CoreOptions.DATA_EVOLUTION_ENABLED, true);
        options.set(CoreOptions.SCAN_IGNORE_LOST_FILE, true);
        when(table.coreOptions()).thenReturn(new CoreOptions(options));
        ManifestEntry appended = appendedRows();
        DataSplit split =
                DataSplit.builder()
                        .withSnapshot(4L)
                        .withPartition(BinaryRow.EMPTY_ROW)
                        .withBucket(0)
                        .withBucketPath("bucket-0")
                        .withDataFiles(Collections.singletonList(appended.file()))
                        .withDataDeletionFiles(
                                Collections.singletonList(new DeletionFile("dv", 0, 16, null)))
                        .build();
        SnapshotReader snapshotReader = mock(SnapshotReader.class, RETURNS_SELF);
        when(table.newSnapshotReader()).thenReturn(snapshotReader);
        SnapshotReader.Plan plan = mock(SnapshotReader.Plan.class);
        when(snapshotReader.read()).thenReturn(plan);
        when(plan.dataSplits()).thenReturn(Collections.singletonList(split));

        InnerTableRead tolerantRead = mock(InnerTableRead.class, RETURNS_SELF);
        when(table.newRead()).thenReturn(tolerantRead);
        @SuppressWarnings("unchecked")
        RecordReader<InternalRow> emptyReader = mock(RecordReader.class);
        when(tolerantRead.createReader(any(Split.class))).thenReturn(emptyReader);

        FileStoreTable strictTable = mock(FileStoreTable.class);
        Map<String, String> strictOptions = new HashMap<>();
        strictOptions.put(CoreOptions.SCAN_IGNORE_CORRUPT_FILE.key(), "false");
        strictOptions.put(CoreOptions.SCAN_IGNORE_LOST_FILE.key(), "false");
        when(table.copy(strictOptions)).thenReturn(strictTable);
        InnerTableRead strictRead = mock(InnerTableRead.class);
        when(strictTable.newRead()).thenReturn(strictRead);
        when(strictRead.withReadType(any(RowType.class))).thenReturn(strictRead);
        when(strictRead.createReader(any(Split.class)))
                .thenThrow(new IOException("Missing file"))
                .thenReturn(emptyReader);

        GlobalIndexVisibilityChecker checker =
                GlobalIndexVisibilityChecker.create(
                        table, append, Collections.singletonList(appended));
        assertThat(checker.visibleIn(latest)).isFalse();
        assertThat(checker.visibleIn(latest)).isTrue();
        assertThat(checker.visibleIn(latest)).isTrue();
        verify(strictRead, times(2)).createReader(any(Split.class));
        verify(snapshotReader, times(2)).read();
    }

    @Test
    void retriesWrappedPlanningIoFailureInTheSameSnapshot() {
        Map<Snapshot, List<IndexManifestEntry>> entries = new HashMap<>();
        Snapshot append = snapshot(entries, index(0, 9, false, 2));
        Snapshot latest = snapshot(entries, index(0, 9, false, 2));
        when(append.id()).thenReturn(3L);
        when(latest.id()).thenReturn(4L);
        FileStoreTable table = mockTable(entries);
        Options options = new Options();
        options.set(CoreOptions.DATA_EVOLUTION_ENABLED, true);
        when(table.coreOptions()).thenReturn(new CoreOptions(options));
        SnapshotReader reader = mock(SnapshotReader.class, RETURNS_SELF);
        when(table.newSnapshotReader()).thenReturn(reader);
        SnapshotReader.Plan plan = mock(SnapshotReader.Plan.class);
        when(plan.dataSplits()).thenReturn(Collections.emptyList());
        IllegalStateException invalidPlan = new IllegalStateException("Invalid plan");
        when(reader.read())
                .thenThrow(invalidPlan)
                .thenThrow(new RuntimeException("Failed to scan manifest", new IOException()))
                .thenReturn(plan);

        GlobalIndexVisibilityChecker checker =
                GlobalIndexVisibilityChecker.create(
                        table, append, Collections.singletonList(appendedRows()));
        assertThatThrownBy(() -> checker.visibleIn(latest)).isSameAs(invalidPlan);
        assertThat(checker.visibleIn(latest)).isFalse();
        assertThat(checker.visibleIn(latest)).isTrue();
        assertThat(checker.visibleIn(latest)).isTrue();
        verify(reader, times(3)).read();
    }

    @Test
    void requiresIndexAndCompactionInTheSameSnapshot() {
        Map<Snapshot, List<IndexManifestEntry>> entries = new HashMap<>();
        Snapshot append = snapshot(entries, index(0, 9, false, 2));
        Snapshot indexed = snapshot(entries, index(0, 20, false, 2));
        Snapshot compacted = snapshot(entries, index(0, 9, false, 2));
        Snapshot complete = snapshot(entries, index(0, 20, false, 2));
        when(append.id()).thenReturn(3L);
        when(indexed.id()).thenReturn(4L);
        when(compacted.id()).thenReturn(4L);
        when(complete.id()).thenReturn(5L);

        FileStoreTable table = mockTable(entries);
        Options options = new Options();
        options.set(CoreOptions.DATA_EVOLUTION_ENABLED, true);
        options.set(CoreOptions.DELETION_VECTORS_ENABLED, true);
        options.set(CoreOptions.VISIBILITY_CALLBACK_CHECK_INTERVAL, Duration.ofMillis(1));
        options.set(CoreOptions.VISIBILITY_CALLBACK_TIMEOUT, Duration.ofSeconds(2));
        when(table.coreOptions()).thenReturn(new CoreOptions(options));
        SnapshotManager snapshots = mock(SnapshotManager.class);
        when(table.snapshotManager()).thenReturn(snapshots);
        when(snapshots.latestSnapshot()).thenReturn(indexed, compacted, complete);

        ManifestEntry appended = appendedRows();
        SnapshotReader indexedReader = mock(SnapshotReader.class, RETURNS_SELF);
        when(indexedReader.readFileIterator())
                .thenReturn(Collections.singletonList(appended).iterator());
        SnapshotReader compactedReader = mock(SnapshotReader.class, RETURNS_SELF);
        when(compactedReader.readFileIterator()).thenReturn(Collections.emptyIterator());
        SnapshotReader.Plan plan = mock(SnapshotReader.Plan.class);
        when(compactedReader.read()).thenReturn(plan);
        DataSplit split =
                DataSplit.builder()
                        .withSnapshot(4L)
                        .withPartition(BinaryRow.EMPTY_ROW)
                        .withBucket(0)
                        .withBucketPath("bucket-0")
                        .withDataFiles(Collections.singletonList(appended.file()))
                        .build();
        when(plan.dataSplits()).thenReturn(Collections.singletonList(split));
        SnapshotReader completeReader = mock(SnapshotReader.class, RETURNS_SELF);
        when(completeReader.readFileIterator()).thenReturn(Collections.emptyIterator());
        SnapshotReader reader = mock(SnapshotReader.class);
        when(reader.withSnapshot(indexed)).thenReturn(indexedReader);
        when(reader.withSnapshot(compacted)).thenReturn(compactedReader);
        when(reader.withSnapshot(complete)).thenReturn(completeReader);
        when(table.newSnapshotReader()).thenReturn(reader);

        new VisibilityWaitCallback(table)
                .call(
                        new CommitCallback.Context(
                                Collections.emptyList(),
                                Collections.singletonList(appended),
                                Collections.emptyList(),
                                append,
                                BatchWriteBuilder.COMMIT_IDENTIFIER));

        verify(snapshots, times(3)).latestSnapshot();
        verify(table, times(4)).newSnapshotReader();
        verify(compactedReader).withRowRanges(Collections.singletonList(new Range(10, 20)));
    }

    @Test
    void checksTheUnionOfGapsAcrossRequiredIndexes() {
        Map<Snapshot, List<IndexManifestEntry>> entries = new HashMap<>();
        Snapshot append = snapshot(entries, index(0, 9, false, 2), index(0, 9, false, 3));
        Snapshot full = snapshot(entries, index(0, 20, false, 2), index(0, 20, false, 3));
        Snapshot partial = snapshot(entries, index(0, 16, false, 2), index(14, 20, false, 3));
        when(append.id()).thenReturn(3L);
        when(full.id()).thenReturn(4L);
        when(partial.id()).thenReturn(5L);
        FileStoreTable table = mockTable(entries);
        Options options = new Options();
        options.set(CoreOptions.DATA_EVOLUTION_ENABLED, true);
        when(table.coreOptions()).thenReturn(new CoreOptions(options));
        SnapshotReader reader = mock(SnapshotReader.class, RETURNS_SELF);
        when(table.newSnapshotReader()).thenReturn(reader);
        SnapshotReader.Plan plan = mock(SnapshotReader.Plan.class);
        when(reader.read()).thenReturn(plan);
        when(plan.dataSplits()).thenReturn(Collections.emptyList());

        GlobalIndexVisibilityChecker checker =
                GlobalIndexVisibilityChecker.create(
                        table, append, Collections.singletonList(appendedRows()));
        assertThat(checker.visibleIn(full)).isTrue();
        verifyNoInteractions(reader);
        assertThat(checker.visibleIn(partial)).isTrue();
        verify(reader).withSnapshot(partial);
        verify(reader).withPartitionFilter(Collections.singletonList(BinaryRow.EMPTY_ROW));
        verify(reader).withRowRanges(Arrays.asList(new Range(10, 13), new Range(17, 20)));
        verify(reader).read();
    }

    @Test
    void ordinaryAppendStillRequiresIndexCoverage() {
        Map<Snapshot, List<IndexManifestEntry>> entries = new HashMap<>();
        Snapshot append = snapshot(entries, index(0, 9, false, 2));
        Snapshot latest = snapshot(entries, index(0, 9, false, 2));
        when(latest.id()).thenReturn(2L);
        FileStoreTable table = mockTable(entries);
        SnapshotReader reader = mock(SnapshotReader.class);
        when(table.newSnapshotReader()).thenReturn(reader);

        GlobalIndexVisibilityChecker checker =
                GlobalIndexVisibilityChecker.create(
                        table, append, Collections.singletonList(appendedRows()));
        assertThat(checker.visibleIn(latest)).isFalse();
        verifyNoInteractions(reader);
    }

    private static FileStoreTable mockTable(Map<Snapshot, List<IndexManifestEntry>> entries) {
        FileStoreTable table = mock(FileStoreTable.class);
        when(table.coreOptions()).thenReturn(new CoreOptions(new Options()));
        FileStore<?> store = mock(FileStore.class);
        IndexFileHandler files = mock(IndexFileHandler.class);
        doReturn(store).when(table).store();
        when(store.newIndexFileHandler()).thenReturn(files);

        when(files.scan(any(Snapshot.class), ArgumentMatchers.<Filter<IndexManifestEntry>>any()))
                .thenAnswer(
                        invocation -> {
                            Filter<IndexManifestEntry> filter = invocation.getArgument(1);
                            return entries.get(invocation.getArgument(0)).stream()
                                    .filter(filter::test)
                                    .collect(Collectors.toList());
                        });
        return table;
    }

    private static Snapshot snapshot(
            Map<Snapshot, List<IndexManifestEntry>> entries, IndexManifestEntry... indexes) {
        Snapshot snapshot = mock(Snapshot.class);
        entries.put(snapshot, Arrays.asList(indexes));
        return snapshot;
    }

    private static IndexManifestEntry index(
            long start, long end, boolean centroid, int... extraFields) {
        byte[] meta =
                centroid
                        ? CentroidIndexMeta.router(new ResultEntry("index", 0, null), 0).meta()
                        : null;
        return new IndexManifestEntry(
                FileKind.ADD,
                BinaryRow.EMPTY_ROW,
                0,
                new IndexFileMeta(
                        centroid ? "ivf-flat" : "btree",
                        "index",
                        0,
                        0,
                        new GlobalIndexMeta(start, end, 1, extraFields, meta),
                        null));
    }

    private static IndexManifestEntry typedRouter(long start, long end, int field, String type) {
        ResultEntry file = CentroidIndexMeta.router(new ResultEntry("router", 0, null), 0);
        byte[] source = new DataEvolutionIndexSourceMeta(1, 0).serialize();
        byte[] descriptor =
                CentroidIndexMeta.withEmptyRangeTypes(
                        file.meta(), new int[] {field}, Collections.singletonMap(field, type));
        return new IndexManifestEntry(
                FileKind.ADD,
                BinaryRow.EMPTY_ROW,
                0,
                new IndexFileMeta(
                        "ivf-flat",
                        "router",
                        0,
                        0,
                        new GlobalIndexMeta(start, end, 1, new int[] {field}, descriptor, source),
                        null));
    }

    private static ManifestEntry appendedRows() {
        DataFileMeta file = mock(DataFileMeta.class);
        when(file.firstRowId()).thenReturn(10L);
        when(file.rowCount()).thenReturn(11L);
        when(file.fileSource()).thenReturn(Optional.of(FileSource.APPEND));
        when(file.fileName()).thenReturn("data.parquet");
        when(file.nonNullRowIdRange()).thenReturn(new Range(10, 20));
        ManifestEntry entry = mock(ManifestEntry.class);
        when(entry.file()).thenReturn(file);
        when(entry.fileName()).thenReturn("data.parquet");
        when(entry.kind()).thenReturn(FileKind.ADD);
        when(entry.partition()).thenReturn(BinaryRow.EMPTY_ROW);
        return entry;
    }
}
