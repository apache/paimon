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

package org.apache.paimon.operation.commit;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.append.dataevolution.SerializationAssignment;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryRowWriter;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.fs.Path;
import org.apache.paimon.globalindex.CentroidIndexMeta;
import org.apache.paimon.globalindex.ResultEntry;
import org.apache.paimon.index.DeletionVectorMeta;
import org.apache.paimon.index.GlobalIndexMeta;
import org.apache.paimon.index.IndexFileHandler;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.manifest.FileEntry;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.manifest.FileSource;
import org.apache.paimon.manifest.IndexManifestEntry;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.manifest.SimpleFileEntry;
import org.apache.paimon.manifest.SimpleFileEntryWithDV;
import org.apache.paimon.operation.commit.RetryCommitResult.CommitFailRetryResult;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.IntType;
import org.apache.paimon.types.RowType;
import org.apache.paimon.types.VarCharType;
import org.apache.paimon.utils.FileStorePathFactory;
import org.apache.paimon.utils.Pair;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.SnapshotManager;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.Logger;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Property;
import org.apache.logging.log4j.core.layout.PatternLayout;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import javax.annotation.Nullable;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.FileNotFoundException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import static org.apache.paimon.data.BinaryRow.EMPTY_ROW;
import static org.apache.paimon.deletionvectors.DeletionVectorsIndexFile.DELETION_VECTORS_INDEX;
import static org.apache.paimon.manifest.FileKind.ADD;
import static org.apache.paimon.manifest.FileKind.DELETE;
import static org.apache.paimon.operation.commit.ConflictDetection.buildBaseEntriesWithDV;
import static org.apache.paimon.operation.commit.ConflictDetection.buildDeltaEntriesWithDV;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class ConflictDetectionTest {

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testMergeOutOfMemoryIsNotFormattedAsConflict(boolean failInBase) {
        OutOfMemoryError failure = new OutOfMemoryError("metadata allocation failed");
        AtomicInteger formatted = new AtomicInteger();
        SimpleFileEntry entry =
                new SimpleFileEntry(
                        ADD,
                        EMPTY_ROW,
                        0,
                        1,
                        0,
                        "allocation-failure",
                        Collections.emptyList(),
                        null,
                        EMPTY_ROW,
                        EMPTY_ROW,
                        null,
                        0L,
                        null) {
                    @Override
                    public FileEntry.Identifier identifier() {
                        throw failure;
                    }

                    @Override
                    public String toStringWithPartition(String partition) {
                        formatted.incrementAndGet();
                        return super.toStringWithPartition(partition);
                    }
                };
        List<SimpleFileEntry> failing = Collections.singletonList(entry);
        List<SimpleFileEntry> empty = Collections.emptyList();
        ConflictDetection detection = createConflictDetection(null, false, false);

        assertThatThrownBy(
                        () ->
                                detection.checkConflicts(
                                        snapshot(1),
                                        failInBase ? failing : empty,
                                        failInBase ? empty : failing,
                                        Collections.emptyList(),
                                        null,
                                        Snapshot.CommitKind.APPEND))
                .isSameAs(failure);
        assertThat(formatted.get()).isZero();
    }

    @Test
    void testFileEntryWithDVToStringPreservesOriginalOutput() {
        // Guard the inherited toString() path after moving DV formatting to toStringWithPartition.
        BinaryRow partition = BinaryRow.singleColumn(12);
        SimpleFileEntry entry = createFileEntryWithRowId("base", ADD, partition, 2, 10L, 3L);
        SimpleFileEntryWithDV entryWithDV = new SimpleFileEntryWithDV(entry, "dv-1");

        assertThat(entryWithDV.toString())
                .isEqualTo(entry + ", {dvFileName=dv-1}")
                .contains("partition=" + partition);
    }

    @Test
    void testConflictEntriesShowPartitionInFullAndSimplifiedExceptions() {
        // Exceed the 50-entry limit in both lists while preserving DV metadata and the cause.
        FileStorePathFactory pathFactory = mock(FileStorePathFactory.class);
        BinaryRow partition = BinaryRow.singleColumn(12);
        BinaryRow changedPartition = BinaryRow.singleColumn(13);
        when(pathFactory.getPartitionString(partition)).thenReturn("hr=12/");
        when(pathFactory.getPartitionString(changedPartition)).thenReturn("hr=13/");
        ConflictDetection detection =
                new AppendConflictDetection(
                        "test-table",
                        "test-user",
                        RowType.of(new IntType()),
                        pathFactory,
                        BucketMode.HASH_FIXED,
                        false,
                        null,
                        null);
        SimpleFileEntry entry = createFileEntryWithRowId("base", ADD, partition, 2, 10L, 3L);
        SimpleFileEntry change =
                createFileEntryWithRowId("changed", DELETE, changedPartition, 2, 13L, 1L);
        List<SimpleFileEntry> baseEntries = new ArrayList<>(Collections.nCopies(49, entry));
        baseEntries.add(createFileEntryWithRowId("base-50", ADD, partition, 2, 13L, 1L));
        baseEntries.add(createFileEntryWithRowId("base-51", ADD, partition, 2, 14L, 1L));
        List<SimpleFileEntry> changes =
                new ArrayList<>(Collections.nCopies(49, new SimpleFileEntryWithDV(change, "dv-1")));
        changes.add(createFileEntryWithRowId("changed-50", DELETE, changedPartition, 2, 14L, 1L));
        changes.add(createFileEntryWithRowId("changed-51", DELETE, changedPartition, 2, 15L, 1L));
        RuntimeException cause = new RuntimeException("original conflict");

        Pair<RuntimeException, RuntimeException> exceptions =
                detection.createConflictException(
                        "commit conflict", "base-user", baseEntries, changes, cause);

        assertThat(exceptions.getLeft())
                .hasMessageContaining("partition=hr=12/")
                .hasMessageContaining("Changes are:\n{kind=DELETE, partition=hr=13/")
                .hasMessageContaining("totalBuckets=1")
                .hasMessageContaining("rowCount=3")
                .hasMessageContaining("fileName=base-51")
                .hasMessageContaining("fileName=changed-51")
                .hasCause(cause);
        assertThat(exceptions.getRight())
                .hasMessageContaining("Base entries are:")
                .hasMessageContaining("Changes are:\n{kind=DELETE, partition=hr=13/")
                .hasMessageContaining("partition=hr=12/")
                .hasMessageContaining("dvFileName=dv-1")
                .hasMessageContaining("fileName=base-50")
                .hasMessageContaining("fileName=changed-50")
                .hasMessageNotContaining("fileName=base-51")
                .hasMessageNotContaining("fileName=changed-51")
                .hasCause(cause);
    }

    @Test
    void testConflictEntriesUseEscapedPartitionPath(@TempDir java.nio.file.Path tempDir) {
        // Use the real formatter to cover escaping and null defaults in a multi-column partition.
        RowType partitionType =
                RowType.of(
                        new DataType[] {new VarCharType(10), new IntType()},
                        new String[] {"dt", "hr"});
        FileStorePathFactory pathFactory =
                new FileStorePathFactory(
                        new Path(tempDir.toString()),
                        partitionType,
                        "default",
                        CoreOptions.FILE_FORMAT.defaultValue().toString(),
                        CoreOptions.DATA_FILE_PREFIX.defaultValue(),
                        CoreOptions.CHANGELOG_FILE_PREFIX.defaultValue(),
                        CoreOptions.PARTITION_GENERATE_LEGACY_NAME.defaultValue(),
                        CoreOptions.FILE_SUFFIX_INCLUDE_COMPRESSION.defaultValue(),
                        CoreOptions.FILE_COMPRESSION.defaultValue(),
                        null,
                        null,
                        CoreOptions.ExternalPathStrategy.NONE,
                        null,
                        false,
                        null);
        BinaryRow partition = new BinaryRow(2);
        BinaryRowWriter writer = new BinaryRowWriter(partition);
        writer.writeString(0, BinaryString.fromString("a/b=c"));
        writer.setNullAt(1);
        writer.complete();
        ConflictDetection detection =
                new AppendConflictDetection(
                        "test-table",
                        "test-user",
                        partitionType,
                        pathFactory,
                        BucketMode.HASH_FIXED,
                        false,
                        null,
                        null);

        Pair<RuntimeException, RuntimeException> exceptions =
                detection.createConflictException(
                        "commit conflict",
                        "base-user",
                        Collections.singletonList(
                                createFileEntryWithRowId("base", ADD, partition, 2, 10L, 3L)),
                        Collections.emptyList(),
                        null);

        assertThat(exceptions.getLeft()).hasMessageContaining("partition=dt=a%2Fb%3Dc/hr=default/");
    }

    @Test
    void testConflictEntriesForNonPartitionedTable() {
        // An empty partition schema should produce an explicit label without a path factory.
        ConflictDetection detection = createConflictDetection(null, false, false);
        SimpleFileEntry entry = createFileEntry("base", ADD);

        Pair<RuntimeException, RuntimeException> exceptions =
                detection.createConflictException(
                        "commit conflict",
                        "base-user",
                        Collections.singletonList(entry),
                        Collections.emptyList(),
                        null);

        assertThat(exceptions.getLeft())
                .isSameAs(exceptions.getRight())
                .hasMessageContaining("partition=<non-partitioned>");
    }

    @Test
    void testConflictEntryFormattingFailurePreservesOriginalOutputAndCause() {
        // A formatting error must not hide the original conflict or discard DV metadata.
        FileStorePathFactory pathFactory = mock(FileStorePathFactory.class);
        BinaryRow partition = BinaryRow.singleColumn(12);
        when(pathFactory.getPartitionString(partition))
                .thenThrow(new IllegalArgumentException("invalid partition"));
        ConflictDetection detection =
                new AppendConflictDetection(
                        "test-table",
                        "test-user",
                        RowType.of(new IntType()),
                        pathFactory,
                        BucketMode.HASH_FIXED,
                        false,
                        null,
                        null);
        RuntimeException cause = new RuntimeException("original conflict");
        SimpleFileEntry entry = createFileEntryWithRowId("base", ADD, partition, 2, 10L, 3L);
        SimpleFileEntryWithDV entryWithDV = new SimpleFileEntryWithDV(entry, "dv-1");

        Pair<RuntimeException, RuntimeException> exceptions =
                detection.createConflictException(
                        "commit conflict",
                        "base-user",
                        Arrays.asList(entry, entryWithDV),
                        Collections.emptyList(),
                        cause);

        assertThat(exceptions.getLeft())
                .hasMessageContaining("Base entries are:\n" + entry + "\n" + entryWithDV)
                .hasCause(cause);
    }

    @Test
    void testConflictMessageLeadsWithSummary() {
        // The first lines must say what conflicted and where, before the long entry lists.
        ConflictDetection detection = createConflictDetection(null, false, false);
        List<SimpleFileEntry> baseEntries =
                new ArrayList<>(Collections.nCopies(60, createFileEntry("base", ADD)));
        List<SimpleFileEntry> changes =
                Arrays.asList(createFileEntry("gone-1", DELETE), createFileEntry("gone-2", DELETE));
        RuntimeException cause = new RuntimeException("Trying to delete file gone-1");

        RuntimeException exception =
                detection.conflict(
                        "File deletion conflicts detected! Give up committing.",
                        snapshot(7),
                        Snapshot.CommitKind.COMPACT,
                        baseEntries,
                        changes,
                        cause);

        assertThat(exception.getMessage())
                .startsWith(
                        "File deletion conflicts detected! Give up committing.\n"
                                + "Conflict summary: commit kind COMPACT, latest snapshot 7, "
                                + "base commit user commit-user, current commit user test-user, "
                                + "60 base entries, 2 changes.\n"
                                + "Cause: Trying to delete file gone-1\n\n")
                .contains("not fully displayed");
        assertThat(exception).hasCause(cause);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testConflictLogsSingleLineWarnAndFullEntriesOnlyAtDebug(boolean debug) {
        // Line-based WARN filters must keep the whole summary; full lists are a DEBUG concern.
        ConflictDetection detection = createConflictDetection(null, false, true);
        List<SimpleFileEntry> baseEntries = new ArrayList<>();
        for (int i = 0; i < 60; i++) {
            baseEntries.add(createFileEntry("base-" + i, ADD));
        }
        List<SimpleFileEntry> changes = Collections.singletonList(createFileEntry("gone", DELETE));

        try (CapturedLogs logs = new CapturedLogs(debug ? Level.DEBUG : Level.WARN)) {
            RuntimeException exception =
                    detection.conflict(
                            "LSM conflicts detected! Give up committing. Conflict files are:\na\nb",
                            snapshot(7),
                            Snapshot.CommitKind.COMPACT,
                            baseEntries,
                            changes,
                            new RuntimeException("first\nsecond"));

            assertThat(exception)
                    .hasMessageContaining("fileName=base-49")
                    .hasMessageNotContaining("fileName=base-50")
                    .hasMessageContaining(
                            "Enable DEBUG logging for " + ConflictDetection.class.getName());
            assertThat(logs.events(Level.WARN))
                    .singleElement()
                    .satisfies(
                            warn -> {
                                assertThat(warn.getMessage().getFormattedMessage())
                                        .isEqualTo(
                                                "LSM conflicts detected! Give up committing. "
                                                        + "Conflict files are: a b "
                                                        + "Conflict summary: commit kind COMPACT, latest snapshot 7, "
                                                        + "base commit user commit-user, current commit user test-user, "
                                                        + "60 base entries, 1 changes. Cause: first second");
                                assertThat(warn.getThrown()).isNull();
                            });
            if (debug) {
                assertThat(logs.events(Level.DEBUG))
                        .singleElement()
                        .satisfies(
                                e ->
                                        assertThat(e.getThrown())
                                                .hasMessageContaining("fileName=base-59")
                                                .hasMessageNotContaining("not fully displayed"));
            } else {
                assertThat(logs.events(Level.DEBUG)).isEmpty();
            }
        }
    }

    @Test
    void testDeletionVectorConflictReportsLatestSnapshotCommitUser() {
        // A failure while enriching DV entries must name the latest snapshot's user as the base.
        ConflictDetection detection =
                ConflictDetection.create(
                        "test-table",
                        "test-user",
                        RowType.of(),
                        null,
                        null,
                        BucketMode.BUCKET_UNAWARE,
                        true,
                        false,
                        false,
                        false,
                        null,
                        null,
                        null);

        Optional<RuntimeException> exception =
                detection.checkConflicts(
                        snapshot(3),
                        Collections.emptyList(),
                        Collections.singletonList(createFileEntry("f1", DELETE)),
                        Arrays.asList(
                                createDvIndexEntry("dv1", ADD, Collections.singletonList("f1")),
                                createDvIndexEntry("dv2", ADD, Collections.singletonList("f1"))),
                        null,
                        Snapshot.CommitKind.COMPACT);

        assertThat(exception)
                .hasValueSatisfying(
                        e ->
                                assertThat(e)
                                        .hasMessageContaining(
                                                "base commit user commit-user, current commit user test-user")
                                        .hasMessageContaining(
                                                "Cause: Delta entry only can have one dv file"));
    }

    @Test
    void testCreateConflictDetectionByTableType() {
        ConflictDetection append = createConflictDetection(null, false, false);
        assertThat(append).isInstanceOf(AppendConflictDetection.class);
        assertThat(append.keyComparator()).isNull();
        assertThat(createConflictDetection(null, false, true))
                .isInstanceOf(PrimaryKeyConflictDetection.class);
        assertThat(createConflictDetection(null, true, false))
                .isInstanceOf(DataEvolutionConflictDetection.class);
        // Data Evolution takes precedence even if a key comparator is supplied.
        assertThat(createConflictDetection(null, true, true))
                .isInstanceOf(DataEvolutionConflictDetection.class);
    }

    @Test
    void testPrimaryKeyClusteringOverrideSkipsLsmConflictCheck() {
        ConflictDetection detection = createConflictDetection(null, false, true, true, null);

        assertThat(
                        detection.checkConflicts(
                                snapshot(1),
                                Collections.singletonList(createLevelFileEntry("base", 1)),
                                Collections.singletonList(createLevelFileEntry("delta", 1)),
                                Collections.emptyList(),
                                null,
                                Snapshot.CommitKind.COMPACT))
                .isEmpty();
    }

    @Test
    void testDataEvolutionCompactScansChangedRowRangesAndAddedFile() {
        CommitScanner scanner = mock(CommitScanner.class);
        DataEvolutionConflictDetection detection =
                (DataEvolutionConflictDetection) createConflictDetection(scanner, true, false);
        Snapshot snapshot = snapshot(1);
        BinaryRow partition = BinaryRow.singleColumn(1);
        List<BinaryRow> changedPartitions = Collections.singletonList(partition);
        Range changedRange = new Range(10, 19);

        ManifestEntry delta = mock(ManifestEntry.class);
        DataFileMeta dataFile = mock(DataFileMeta.class);
        when(delta.kind()).thenReturn(ADD);
        when(delta.file()).thenReturn(dataFile);
        when(dataFile.fileName()).thenReturn("added");
        when(dataFile.firstRowId()).thenReturn(10L);
        when(dataFile.nonNullRowIdRange()).thenReturn(changedRange);
        when(scanner.readAllEntriesFromChangedRowRanges(
                        snapshot, changedPartitions, Collections.singletonList(changedRange)))
                .thenReturn(Collections.emptyList());
        when(scanner.readAllEntriesFromDataFiles(
                        snapshot, changedPartitions, Collections.singleton("added")))
                .thenReturn(Collections.emptyList());

        assertThat(
                        detection.scanBaseDataFiles(
                                snapshot,
                                changedPartitions,
                                Collections.singletonList(delta),
                                Collections.emptyList(),
                                Snapshot.CommitKind.COMPACT,
                                null,
                                false))
                .isEmpty();
        verify(scanner)
                .readAllEntriesFromChangedRowRanges(
                        snapshot, changedPartitions, Collections.singletonList(changedRange));
        verify(scanner)
                .readAllEntriesFromDataFiles(
                        snapshot, changedPartitions, Collections.singleton("added"));
    }

    @Test
    void testDataEvolutionCompactSupplementsReferencedDataFiles() {
        CommitScanner scanner = mock(CommitScanner.class);
        DataEvolutionConflictDetection detection =
                (DataEvolutionConflictDetection) createConflictDetection(scanner, true, false);
        Snapshot snapshot = snapshot(1);
        BinaryRow partition = BinaryRow.singleColumn(1);
        List<BinaryRow> changedPartitions = Collections.singletonList(partition);
        Range changedRange = new Range(10, 19);

        ManifestEntry added = manifestEntry(ADD, "added", 10L, changedRange);
        ManifestEntry deleted = manifestEntry(DELETE, "legacy", null, null);
        SimpleFileEntry rangeBase =
                createFileEntryWithRowId("range-base", ADD, partition, 0, 10L, 10L);
        SimpleFileEntry legacyBase = createFileEntry("legacy", ADD);
        SimpleFileEntry dvBase = createFileEntry("dv-base", ADD);
        Set<String> referencedFiles = new HashSet<>(Arrays.asList("added", "legacy", "dv-base"));
        when(scanner.readAllEntriesFromChangedRowRanges(
                        snapshot, changedPartitions, Collections.singletonList(changedRange)))
                .thenReturn(Collections.singletonList(rangeBase));
        when(scanner.readAllEntriesFromDataFiles(snapshot, changedPartitions, referencedFiles))
                .thenReturn(Arrays.asList(legacyBase, dvBase));

        assertThat(
                        detection.scanBaseDataFiles(
                                snapshot,
                                changedPartitions,
                                Arrays.asList(added, deleted),
                                Collections.singletonList(
                                        createDvIndexEntry(
                                                "dv", ADD, Collections.singletonList("dv-base"))),
                                Snapshot.CommitKind.COMPACT,
                                null,
                                false))
                .containsExactly(rangeBase, legacyBase, dvBase);
        verify(scanner).readAllEntriesFromDataFiles(snapshot, changedPartitions, referencedFiles);
    }

    @Test
    void testDataEvolutionCompactWithoutRowRangesSkipsScan() {
        CommitScanner scanner = mock(CommitScanner.class);
        DataEvolutionConflictDetection detection =
                (DataEvolutionConflictDetection) createConflictDetection(scanner, true, false);
        Snapshot previousSnapshot = snapshot(1);
        Snapshot latestSnapshot = snapshot(2);
        List<BinaryRow> changedPartitions = Collections.singletonList(BinaryRow.singleColumn(1));
        SimpleFileEntry oldBase = createFileEntry("old", ADD);
        List<SimpleFileEntry> cachedBase = Collections.singletonList(oldBase);
        CommitFailRetryResult previousAttempt = commitFailRetryResult(previousSnapshot, cachedBase);

        assertThat(
                        detection.scanBaseDataFiles(
                                latestSnapshot,
                                changedPartitions,
                                Collections.emptyList(),
                                Collections.emptyList(),
                                Snapshot.CommitKind.COMPACT,
                                previousAttempt,
                                false))
                .isEmpty();
        verifyNoInteractions(scanner);
    }

    @Test
    void testRetryFallsBackWhenCachedScanCannotBeReused() {
        CommitScanner scanner = mock(CommitScanner.class);
        ConflictDetection detection = createConflictDetection(scanner, false, false);
        Snapshot previousSnapshot = snapshot(1);
        Snapshot latestSnapshot = snapshot(2);
        List<BinaryRow> changedPartitions = Collections.singletonList(BinaryRow.singleColumn(1));
        List<SimpleFileEntry> cachedBase =
                Collections.singletonList(createFileEntry("cached", ADD));
        List<SimpleFileEntry> expected = Collections.singletonList(createFileEntry("latest", ADD));
        when(scanner.readAllEntriesFromChangedPartitions(latestSnapshot, changedPartitions))
                .thenReturn(expected);

        assertThat(
                        detection.scanBaseDataFiles(
                                latestSnapshot,
                                changedPartitions,
                                Collections.emptyList(),
                                Collections.emptyList(),
                                Snapshot.CommitKind.APPEND,
                                commitFailRetryResult(null, cachedBase),
                                false))
                .isSameAs(expected);
        assertThat(
                        detection.scanBaseDataFiles(
                                latestSnapshot,
                                changedPartitions,
                                Collections.emptyList(),
                                Collections.emptyList(),
                                Snapshot.CommitKind.APPEND,
                                commitFailRetryResult(previousSnapshot, null),
                                false))
                .isSameAs(expected);
        assertThat(
                        detection.scanBaseDataFiles(
                                latestSnapshot,
                                changedPartitions,
                                Collections.emptyList(),
                                Collections.emptyList(),
                                Snapshot.CommitKind.APPEND,
                                commitFailRetryResult(previousSnapshot, cachedBase),
                                true))
                .isSameAs(expected);
        verify(scanner, times(3))
                .readAllEntriesFromChangedPartitions(latestSnapshot, changedPartitions);
        verify(scanner, never())
                .readIncrementalChanges(previousSnapshot, latestSnapshot, changedPartitions);
    }

    @Test
    void testDataEvolutionOverwriteScansDeletedFileRowRange() {
        CommitScanner scanner = mock(CommitScanner.class);
        DataEvolutionConflictDetection detection =
                (DataEvolutionConflictDetection) createConflictDetection(scanner, true, false);
        Snapshot snapshot = snapshot(1);
        BinaryRow partition = BinaryRow.singleColumn(1);
        List<BinaryRow> changedPartitions = Collections.singletonList(partition);
        Range changedRange = new Range(10, 19);

        ManifestEntry deleted = manifestEntry(DELETE, "deleted", 10L, changedRange);
        SimpleFileEntry base = createFileEntryWithRowId("deleted", ADD, partition, 0, 10L, 10L);
        when(scanner.readAllEntriesFromChangedRowRanges(
                        snapshot, changedPartitions, Collections.singletonList(changedRange)))
                .thenReturn(Collections.singletonList(base));

        assertThat(
                        detection.scanBaseDataFiles(
                                snapshot,
                                changedPartitions,
                                Collections.singletonList(deleted),
                                Collections.emptyList(),
                                Snapshot.CommitKind.OVERWRITE,
                                null,
                                false))
                .containsExactly(base);
        verify(scanner, never())
                .readAllEntriesFromDataFiles(
                        snapshot, changedPartitions, Collections.singleton("deleted"));
        verify(scanner, never()).readAllEntriesFromChangedPartitions(snapshot, changedPartitions);
    }

    @Test
    void testDataEvolutionOverwriteScansDeletionVectorDataFile() {
        CommitScanner scanner = mock(CommitScanner.class);
        DataEvolutionConflictDetection detection =
                (DataEvolutionConflictDetection) createConflictDetection(scanner, true, false);
        Snapshot snapshot = snapshot(1);
        List<BinaryRow> changedPartitions = Collections.singletonList(BinaryRow.singleColumn(1));
        SimpleFileEntry base = createFileEntry("base", ADD);
        when(scanner.readAllEntriesFromDataFiles(
                        snapshot, changedPartitions, Collections.singleton("base")))
                .thenReturn(Collections.singletonList(base));

        assertThat(
                        detection.scanBaseDataFiles(
                                snapshot,
                                changedPartitions,
                                Collections.emptyList(),
                                Collections.singletonList(
                                        createDvIndexEntry(
                                                "dv", ADD, Collections.singletonList("base"))),
                                Snapshot.CommitKind.OVERWRITE,
                                null,
                                false))
                .containsExactly(base);
        verify(scanner, never()).readAllEntriesFromChangedPartitions(snapshot, changedPartitions);
    }

    @Test
    void testDataEvolutionOverwriteSupplementsLegacyDeletedFile() {
        CommitScanner scanner = mock(CommitScanner.class);
        DataEvolutionConflictDetection detection =
                (DataEvolutionConflictDetection) createConflictDetection(scanner, true, false);
        Snapshot snapshot = snapshot(1);
        BinaryRow partition = BinaryRow.singleColumn(1);
        List<BinaryRow> changedPartitions = Collections.singletonList(partition);
        Range changedRange = new Range(10, 19);

        ManifestEntry added = manifestEntry(ADD, "added", 10L, changedRange);
        ManifestEntry deleted = manifestEntry(DELETE, "legacy", null, null);
        SimpleFileEntry rangeBase =
                createFileEntryWithRowId("range-base", ADD, partition, 0, 10L, 10L);
        SimpleFileEntry legacyBase = createFileEntry("legacy", ADD);
        when(scanner.readAllEntriesFromChangedRowRanges(
                        snapshot, changedPartitions, Collections.singletonList(changedRange)))
                .thenReturn(Collections.singletonList(rangeBase));
        when(scanner.readAllEntriesFromDataFiles(
                        snapshot,
                        changedPartitions,
                        new HashSet<>(Arrays.asList("added", "legacy"))))
                .thenReturn(Collections.singletonList(legacyBase));

        assertThat(
                        detection.scanBaseDataFiles(
                                snapshot,
                                changedPartitions,
                                Arrays.asList(added, deleted),
                                Collections.emptyList(),
                                Snapshot.CommitKind.OVERWRITE,
                                null,
                                false))
                .containsExactly(rangeBase, legacyBase);
        verify(scanner, never()).readAllEntriesFromChangedPartitions(snapshot, changedPartitions);
    }

    @Test
    void testDataEvolutionOverwriteWithoutSelectorsSkipsScan() {
        CommitScanner scanner = mock(CommitScanner.class);
        DataEvolutionConflictDetection detection =
                (DataEvolutionConflictDetection) createConflictDetection(scanner, true, false);
        Snapshot snapshot = snapshot(1);
        List<BinaryRow> changedPartitions = Collections.singletonList(BinaryRow.singleColumn(1));

        assertThat(
                        detection.scanBaseDataFiles(
                                snapshot,
                                changedPartitions,
                                Collections.emptyList(),
                                Collections.emptyList(),
                                Snapshot.CommitKind.OVERWRITE,
                                null,
                                false))
                .isEmpty();
        verifyNoInteractions(scanner);
    }

    @Test
    void testDataEvolutionAppendDataFileWithoutRowIdScansReferencedFile() {
        CommitScanner scanner = mock(CommitScanner.class);
        DataEvolutionConflictDetection detection =
                (DataEvolutionConflictDetection) createConflictDetection(scanner, true, false);
        Snapshot snapshot = snapshot(1);
        List<BinaryRow> changedPartitions = Collections.singletonList(BinaryRow.singleColumn(1));
        Set<String> referencedDataFiles = Collections.singleton("new");
        List<SimpleFileEntry> expected = Collections.singletonList(createFileEntry("new", ADD));
        when(scanner.readAllEntriesFromDataFiles(snapshot, changedPartitions, referencedDataFiles))
                .thenReturn(expected);

        assertThat(
                        detection.scanBaseDataFiles(
                                snapshot,
                                changedPartitions,
                                Collections.singletonList(manifestEntry(ADD, "new", null, null)),
                                Collections.emptyList(),
                                Snapshot.CommitKind.APPEND,
                                null,
                                false))
                .isSameAs(expected);
        verify(scanner)
                .readAllEntriesFromDataFiles(snapshot, changedPartitions, referencedDataFiles);
        verify(scanner, never()).readAllEntriesFromChangedPartitions(snapshot, changedPartitions);
    }

    @Test
    void testDataEvolutionAppendDataFilesUseSelectiveScans() {
        CommitScanner scanner = mock(CommitScanner.class);
        DataEvolutionConflictDetection detection =
                (DataEvolutionConflictDetection) createConflictDetection(scanner, true, false);
        Snapshot snapshot = snapshot(1);
        BinaryRow partition = BinaryRow.singleColumn(1);
        List<BinaryRow> changedPartitions = Collections.singletonList(partition);
        Range changedRange = new Range(10, 19);
        SimpleFileEntry rangeBase =
                createFileEntryWithRowId("updated", ADD, partition, 0, 10L, 10L);
        SimpleFileEntry referencedBase = createFileEntry("duplicate", ADD);
        when(scanner.readAllEntriesFromChangedRowRanges(
                        snapshot, changedPartitions, Collections.singletonList(changedRange)))
                .thenReturn(Collections.singletonList(rangeBase));
        when(scanner.readAllEntriesFromDataFiles(
                        snapshot, changedPartitions, Collections.singleton("duplicate")))
                .thenReturn(Collections.singletonList(referencedBase));

        assertThat(
                        detection.scanBaseDataFiles(
                                snapshot,
                                changedPartitions,
                                Arrays.asList(
                                        manifestEntry(ADD, "updated", 10L, changedRange),
                                        manifestEntry(ADD, "duplicate", null, null)),
                                Collections.emptyList(),
                                Snapshot.CommitKind.APPEND,
                                null,
                                false))
                .containsExactly(rangeBase, referencedBase);
        verify(scanner)
                .readAllEntriesFromChangedRowRanges(
                        snapshot, changedPartitions, Collections.singletonList(changedRange));
        verify(scanner)
                .readAllEntriesFromDataFiles(
                        snapshot, changedPartitions, Collections.singleton("duplicate"));
        verify(scanner, never()).readAllEntriesFromChangedPartitions(snapshot, changedPartitions);
    }

    @Test
    void testDataEvolutionIndexOnlyAppendScansChangedRowRanges() {
        CommitScanner scanner = mock(CommitScanner.class);
        DataEvolutionConflictDetection detection =
                (DataEvolutionConflictDetection) createConflictDetection(scanner, true, false);
        Snapshot snapshot = snapshot(1);
        BinaryRow partition = BinaryRow.singleColumn(1);
        List<BinaryRow> changedPartitions = Collections.singletonList(partition);
        Range changedRange = new Range(10, 19);
        List<SimpleFileEntry> expected =
                Collections.singletonList(
                        createFileEntryWithRowId("base", ADD, partition, 0, 10L, 10L));
        when(scanner.readAllEntriesFromChangedRowRanges(
                        snapshot, changedPartitions, Collections.singletonList(changedRange)))
                .thenReturn(expected);

        assertThat(
                        detection.scanBaseDataFiles(
                                snapshot,
                                changedPartitions,
                                Collections.emptyList(),
                                Collections.singletonList(
                                        createGlobalIndexEntry(
                                                "idx",
                                                ADD,
                                                partition,
                                                changedRange.from,
                                                changedRange.to)),
                                Snapshot.CommitKind.APPEND,
                                null,
                                false))
                .containsExactlyElementsOf(expected);
        verify(scanner)
                .readAllEntriesFromChangedRowRanges(
                        snapshot, changedPartitions, Collections.singletonList(changedRange));
        verify(scanner, never()).readAllEntriesFromChangedPartitions(snapshot, changedPartitions);
    }

    @Test
    void testAppendScansChangedPartitions() {
        CommitScanner scanner = mock(CommitScanner.class);
        ConflictDetection detection = createConflictDetection(scanner, false, false);
        Snapshot snapshot = snapshot(1);
        List<BinaryRow> changedPartitions = Collections.singletonList(BinaryRow.singleColumn(1));
        List<SimpleFileEntry> expected = Collections.singletonList(createFileEntry("base", ADD));
        when(scanner.readAllEntriesFromChangedPartitions(snapshot, changedPartitions))
                .thenReturn(expected);

        assertThat(
                        detection.scanBaseDataFiles(
                                snapshot,
                                changedPartitions,
                                Collections.emptyList(),
                                Collections.emptyList(),
                                Snapshot.CommitKind.APPEND,
                                null,
                                false))
                .isSameAs(expected);
        verify(scanner).readAllEntriesFromChangedPartitions(snapshot, changedPartitions);
    }

    @Test
    void testAppendSkipsDataEvolutionConflictChecks() {
        ConflictDetection detection = createConflictDetection(null, false, false);

        Optional<RuntimeException> exception =
                detection.checkConflicts(
                        snapshot(1),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        Collections.singletonList(
                                createGlobalIndexEntry("idx", ADD, BinaryRow.EMPTY_ROW, 0, 149)),
                        null,
                        Snapshot.CommitKind.APPEND);

        assertThat(exception).isEmpty();
    }

    @Test
    public void testBuildBaseEntriesWithDV() {
        {
            // Scene 1
            List<SimpleFileEntry> baseEntries = new ArrayList<>();
            baseEntries.add(createFileEntry("f1", ADD));
            baseEntries.add(createFileEntry("f2", ADD));

            List<IndexManifestEntry> deltaIndexEntries = new ArrayList<>();
            deltaIndexEntries.add(createDvIndexEntry("dv1", ADD, Arrays.asList("f2")));

            assertThat(buildBaseEntriesWithDV(baseEntries, deltaIndexEntries))
                    .containsExactlyInAnyOrder(
                            createFileEntryWithDV("f1", ADD, null),
                            createFileEntryWithDV("f2", ADD, "dv1"));
        }

        {
            // Scene 2: skip delete dv
            List<SimpleFileEntry> baseEntries = new ArrayList<>();
            baseEntries.add(createFileEntry("f1", ADD));
            baseEntries.add(createFileEntry("f2", ADD));

            List<IndexManifestEntry> deltaIndexEntries = new ArrayList<>();
            deltaIndexEntries.add(createDvIndexEntry("dv1", DELETE, Arrays.asList("f2")));

            assertThat(buildBaseEntriesWithDV(baseEntries, deltaIndexEntries))
                    .containsExactlyInAnyOrder(
                            createFileEntryWithDV("f1", ADD, null),
                            createFileEntryWithDV("f2", ADD, null));
        }
    }

    @Test
    public void testBuildDeltaEntriesWithDV() {
        {
            // Scene 1: update f2's dv
            List<SimpleFileEntry> baseEntries = new ArrayList<>();
            baseEntries.add(createFileEntryWithDV("f1", ADD, "dv1"));
            baseEntries.add(createFileEntryWithDV("f2", ADD, null));

            List<SimpleFileEntry> deltaEntries = new ArrayList<>();
            deltaEntries.add(createFileEntry("f2", DELETE));
            deltaEntries.add(createFileEntry("f2_new", ADD));

            List<IndexManifestEntry> deltaIndexEntries = new ArrayList<>();
            deltaIndexEntries.add(createDvIndexEntry("dv2", ADD, Arrays.asList("f2_new")));

            assertThat(buildDeltaEntriesWithDV(baseEntries, deltaEntries, deltaIndexEntries))
                    .containsExactlyInAnyOrder(
                            createFileEntryWithDV("f2", DELETE, null),
                            createFileEntryWithDV("f2_new", ADD, "dv2"));
        }

        {
            // Scene 2: update f2 and merge f1's dv
            List<SimpleFileEntry> baseEntries = new ArrayList<>();
            baseEntries.add(createFileEntryWithDV("f1", ADD, "dv1"));
            baseEntries.add(createFileEntryWithDV("f2", ADD, null));

            List<SimpleFileEntry> deltaEntries = new ArrayList<>();
            deltaEntries.add(createFileEntry("f2", DELETE));
            deltaEntries.add(createFileEntry("f2_new", ADD));
            deltaEntries.add(createFileEntry("f3", ADD));

            List<IndexManifestEntry> deltaIndexEntries = new ArrayList<>();
            deltaIndexEntries.add(createDvIndexEntry("dv1", DELETE, Arrays.asList("f1")));
            deltaIndexEntries.add(createDvIndexEntry("dv2", ADD, Arrays.asList("f1", "f2_new")));

            assertThat(buildDeltaEntriesWithDV(baseEntries, deltaEntries, deltaIndexEntries))
                    .containsExactlyInAnyOrder(
                            createFileEntryWithDV("f1", DELETE, "dv1"),
                            createFileEntryWithDV("f1", ADD, "dv2"),
                            createFileEntryWithDV("f2", DELETE, null),
                            createFileEntryWithDV("f2_new", ADD, "dv2"),
                            createFileEntryWithDV("f3", ADD, null));
        }

        {
            // Scene 3: update f2 (with dv) and merge f1's dv
            List<SimpleFileEntry> baseEntries = new ArrayList<>();
            baseEntries.add(createFileEntryWithDV("f1", ADD, "dv1"));
            baseEntries.add(createFileEntryWithDV("f2", ADD, "dv2"));

            List<SimpleFileEntry> deltaEntries = new ArrayList<>();
            deltaEntries.add(createFileEntry("f2", DELETE));
            deltaEntries.add(createFileEntry("f2_new", ADD));
            deltaEntries.add(createFileEntry("f3", ADD));

            List<IndexManifestEntry> deltaIndexEntries = new ArrayList<>();
            deltaIndexEntries.add(createDvIndexEntry("dv1", DELETE, Arrays.asList("f1")));
            deltaIndexEntries.add(createDvIndexEntry("dv2", DELETE, Arrays.asList("f2")));
            deltaIndexEntries.add(createDvIndexEntry("dv3", ADD, Arrays.asList("f1", "f2_new")));

            assertThat(buildDeltaEntriesWithDV(baseEntries, deltaEntries, deltaIndexEntries))
                    .containsExactlyInAnyOrder(
                            createFileEntryWithDV("f1", DELETE, "dv1"),
                            createFileEntryWithDV("f1", ADD, "dv3"),
                            createFileEntryWithDV("f2", DELETE, "dv2"),
                            createFileEntryWithDV("f2_new", ADD, "dv3"),
                            createFileEntryWithDV("f3", ADD, null));
        }

        {
            // Scene 4: full compact
            List<SimpleFileEntry> baseEntries = new ArrayList<>();
            baseEntries.add(createFileEntryWithDV("f1", ADD, null));
            baseEntries.add(createFileEntryWithDV("f2", ADD, "dv1"));
            baseEntries.add(createFileEntryWithDV("f3", ADD, "dv1"));
            baseEntries.add(createFileEntryWithDV("f4", ADD, "dv2"));

            List<SimpleFileEntry> deltaEntries = new ArrayList<>();
            deltaEntries.add(createFileEntry("f1", DELETE));
            deltaEntries.add(createFileEntry("f2", DELETE));
            deltaEntries.add(createFileEntry("f3", DELETE));
            deltaEntries.add(createFileEntry("f4", DELETE));
            deltaEntries.add(createFileEntry("f5_compact", ADD));

            List<IndexManifestEntry> deltaIndexEntries = new ArrayList<>();
            deltaIndexEntries.add(createDvIndexEntry("dv1", DELETE, Arrays.asList("f2", "f3")));
            deltaIndexEntries.add(createDvIndexEntry("dv2", DELETE, Arrays.asList("f4")));

            assertThat(buildDeltaEntriesWithDV(baseEntries, deltaEntries, deltaIndexEntries))
                    .containsExactlyInAnyOrder(
                            createFileEntryWithDV("f1", DELETE, null),
                            createFileEntryWithDV("f2", DELETE, "dv1"),
                            createFileEntryWithDV("f3", DELETE, "dv1"),
                            createFileEntryWithDV("f4", DELETE, "dv2"),
                            createFileEntryWithDV("f5_compact", ADD, null));
        }

        {
            // Scene 5: merge into with update, delete and insert
            List<SimpleFileEntry> baseEntries = new ArrayList<>();
            baseEntries.add(createFileEntryWithDV("f1", ADD, null));
            baseEntries.add(createFileEntryWithDV("f2", ADD, null));
            baseEntries.add(createFileEntryWithDV("f3", ADD, "dv1"));
            baseEntries.add(createFileEntryWithDV("f4", ADD, "dv1"));
            baseEntries.add(createFileEntryWithDV("f5", ADD, "dv2"));

            List<SimpleFileEntry> deltaEntries = new ArrayList<>();
            deltaEntries.add(createFileEntry("f2", DELETE));
            deltaEntries.add(createFileEntry("f3", DELETE));
            deltaEntries.add(createFileEntry("f3_new", ADD));
            deltaEntries.add(createFileEntry("f7", ADD));

            List<IndexManifestEntry> deltaIndexEntries = new ArrayList<>();
            deltaIndexEntries.add(createDvIndexEntry("dv1", DELETE, Arrays.asList("f3", "f4")));
            deltaIndexEntries.add(createDvIndexEntry("dv2", DELETE, Arrays.asList("f5")));
            deltaIndexEntries.add(createDvIndexEntry("dv3", ADD, Arrays.asList("f1", "f4", "f5")));

            assertThat(buildDeltaEntriesWithDV(baseEntries, deltaEntries, deltaIndexEntries))
                    .containsExactlyInAnyOrder(
                            createFileEntryWithDV("f1", DELETE, null),
                            createFileEntryWithDV("f1", ADD, "dv3"),
                            createFileEntryWithDV("f2", DELETE, null),
                            createFileEntryWithDV("f3", DELETE, "dv1"),
                            createFileEntryWithDV("f3_new", ADD, null),
                            createFileEntryWithDV("f4", DELETE, "dv1"),
                            createFileEntryWithDV("f4", ADD, "dv3"),
                            createFileEntryWithDV("f5", DELETE, "dv2"),
                            createFileEntryWithDV("f5", ADD, "dv3"),
                            createFileEntryWithDV("f7", ADD, null));
        }
    }

    @Test
    public void testConflictDeletionWithDV() {
        {
            // Scene 1: base -------------> update2 (conflict)
            //           f1          ^         <f1, +dv2>
            //                       |
            //                  update1 (finished)
            //                    <f1, +dv1>
            List<SimpleFileEntry> update1Entries = new ArrayList<>();
            update1Entries.add(createFileEntryWithDV("f1", ADD, "dv1"));

            List<SimpleFileEntry> update2DeltaEntries = new ArrayList<>();

            List<IndexManifestEntry> update2DeltaIndexEntries = new ArrayList<>();
            update2DeltaIndexEntries.add(createDvIndexEntry("dv2", ADD, Arrays.asList("f1")));

            List<SimpleFileEntry> update2DeltaEntriesWithDV =
                    buildDeltaEntriesWithDV(
                            update1Entries, update2DeltaEntries, update2DeltaIndexEntries);
            assertThat(update2DeltaEntriesWithDV)
                    .containsExactlyInAnyOrder(
                            createFileEntryWithDV("f1", DELETE, null),
                            createFileEntryWithDV("f1", ADD, "dv2"));
            assertConflict(update1Entries, update2DeltaEntriesWithDV);
        }

        {
            // Scene 2: base -------------> update2 (conflict)
            //         <f1, dv0>     ^        <f1, +dv2>
            //                       |
            //                  update1 (finished)
            //                    <f1, +dv1>
            List<SimpleFileEntry> update1Entries = new ArrayList<>();
            update1Entries.add(createFileEntryWithDV("f1", ADD, "dv1"));

            List<SimpleFileEntry> update2DeltaEntries = new ArrayList<>();

            List<IndexManifestEntry> update2DeltaIndexEntries = new ArrayList<>();
            update2DeltaIndexEntries.add(createDvIndexEntry("dv0", DELETE, Arrays.asList("f1")));
            update2DeltaIndexEntries.add(createDvIndexEntry("dv2", ADD, Arrays.asList("f1")));

            List<SimpleFileEntry> update2DeltaEntriesWithDV =
                    buildDeltaEntriesWithDV(
                            update1Entries, update2DeltaEntries, update2DeltaIndexEntries);
            assertThat(update2DeltaEntriesWithDV)
                    .containsExactlyInAnyOrder(
                            createFileEntryWithDV("f1", DELETE, "dv0"),
                            createFileEntryWithDV("f1", ADD, "dv2"));
            assertConflict(update1Entries, update2DeltaEntriesWithDV);
        }

        {
            // Scene 3: base -------------> update2 (conflict)
            //         <f1, dv0>      ^     <-f1, -dv0>, <+f3, null>
            //                        |
            //                  update1 (finished)
            //                 <-f1, -dv0>, <+f2, dv1>
            List<SimpleFileEntry> update1Entries = new ArrayList<>();
            update1Entries.add(createFileEntryWithDV("f2", ADD, "dv1"));

            List<SimpleFileEntry> update2DeltaEntries = new ArrayList<>();
            update2DeltaEntries.add(createFileEntry("f1", DELETE));
            update2DeltaEntries.add(createFileEntry("f3", ADD));

            List<IndexManifestEntry> update2DeltaIndexEntries = new ArrayList<>();
            update2DeltaIndexEntries.add(createDvIndexEntry("dv0", DELETE, Arrays.asList("f1")));

            List<SimpleFileEntry> update2DeltaEntriesWithDV =
                    buildDeltaEntriesWithDV(
                            update1Entries, update2DeltaEntries, update2DeltaIndexEntries);
            assertThat(update2DeltaEntriesWithDV)
                    .containsExactlyInAnyOrder(
                            createFileEntryWithDV("f1", DELETE, "dv0"),
                            createFileEntryWithDV("f3", ADD, null));
            assertConflict(update1Entries, update2DeltaEntriesWithDV);
        }
    }

    private SimpleFileEntry createFileEntry(String fileName, FileKind kind) {
        return new SimpleFileEntry(
                kind,
                EMPTY_ROW,
                0,
                1,
                0,
                fileName,
                Collections.emptyList(),
                null,
                EMPTY_ROW,
                EMPTY_ROW,
                null,
                0L,
                null);
    }

    private SimpleFileEntry createLevelFileEntry(String fileName, int level) {
        return new SimpleFileEntry(
                ADD,
                EMPTY_ROW,
                0,
                1,
                level,
                fileName,
                Collections.emptyList(),
                null,
                EMPTY_ROW,
                EMPTY_ROW,
                null,
                0L,
                null);
    }

    private SimpleFileEntryWithDV createFileEntryWithDV(
            String fileName, FileKind kind, @Nullable String dvFileName) {
        return new SimpleFileEntryWithDV(createFileEntry(fileName, kind), dvFileName);
    }

    private IndexManifestEntry createDvIndexEntry(
            String fileName, FileKind kind, List<String> fileNames) {
        LinkedHashMap<String, DeletionVectorMeta> dvRanges = new LinkedHashMap<>();
        for (String name : fileNames) {
            dvRanges.put(name, new DeletionVectorMeta(name, 1, 1, 1L));
        }
        return new IndexManifestEntry(
                kind,
                EMPTY_ROW,
                0,
                new IndexFileMeta(
                        DELETION_VECTORS_INDEX, fileName, 11, dvRanges.size(), dvRanges, null));
    }

    private IndexManifestEntry createGlobalIndexEntry(
            String fileName, FileKind kind, BinaryRow partition, long from, long to) {
        return createGlobalIndexEntry(fileName, kind, partition, 0, from, to);
    }

    private IndexManifestEntry createGlobalIndexEntry(
            String fileName, FileKind kind, BinaryRow partition, int bucket, long from, long to) {
        return new IndexManifestEntry(
                kind,
                partition,
                bucket,
                new IndexFileMeta(
                        "btree",
                        fileName,
                        11,
                        1,
                        new GlobalIndexMeta(from, to, 0, null, null),
                        null));
    }

    private void assertConflict(
            List<SimpleFileEntry> baseEntries, List<SimpleFileEntry> deltaEntries) {
        ArrayList<SimpleFileEntry> simpleFileEntryWithDVS = new ArrayList<>(baseEntries);
        simpleFileEntryWithDVS.addAll(deltaEntries);
        Collection<SimpleFileEntry> merged = FileEntry.mergeEntries(simpleFileEntryWithDVS);
        int deleteCount = 0;
        for (SimpleFileEntry simpleFileEntryWithDV : merged) {
            if (simpleFileEntryWithDV.kind().equals(FileKind.DELETE)) {
                deleteCount++;
            }
        }
        assert (deleteCount > 0);
    }

    @Test
    void testShouldBeOverwriteCommit() {
        DataEvolutionConflictDetection detection = createConflictDetection();

        List<SimpleFileEntry> addOnlyEntries = new ArrayList<>();
        addOnlyEntries.add(createFileEntry("f1", ADD));
        addOnlyEntries.add(createFileEntry("f2", ADD));
        assertThat(detection.shouldBeOverwriteCommit(addOnlyEntries, Collections.emptyList()))
                .isFalse();

        assertThat(
                        detection.shouldBeOverwriteCommit(
                                Collections.emptyList(), Collections.emptyList()))
                .isFalse();

        List<SimpleFileEntry> deleteEntries = new ArrayList<>();
        deleteEntries.add(createFileEntry("f1", DELETE));
        deleteEntries.add(createFileEntry("f2", ADD));
        assertThat(detection.shouldBeOverwriteCommit(deleteEntries, Collections.emptyList()))
                .isTrue();

        List<IndexManifestEntry> dvIndexFiles = new ArrayList<>();
        dvIndexFiles.add(createDvIndexEntry("dv1", ADD, Arrays.asList("f1")));
        assertThat(detection.shouldBeOverwriteCommit(Collections.emptyList(), dvIndexFiles))
                .isTrue();

        detection.setRowIdCheckFromSnapshot(1L);
        assertThat(detection.shouldBeOverwriteCommit(addOnlyEntries, Collections.emptyList()))
                .isFalse();
    }

    @Test
    void testMaterializeDvRowIdCheckOnlyAppliesToCompactCommit() {
        DataEvolutionConflictDetection detection = createConflictDetection();

        detection.setRowIdCheckFromSnapshotForMaterializeDvCompaction(1L);
        assertThat(detection.shouldCheckRowIdFromSnapshot(Snapshot.CommitKind.APPEND)).isFalse();
        assertThat(detection.shouldCheckRowIdFromSnapshot(Snapshot.CommitKind.OVERWRITE)).isFalse();
        assertThat(detection.shouldCheckRowIdFromSnapshot(Snapshot.CommitKind.COMPACT)).isTrue();
        assertThat(detection.shouldCheckHistoricalRowIdEntry(FileKind.ADD)).isTrue();
        assertThat(detection.shouldCheckHistoricalRowIdEntry(FileKind.DELETE)).isFalse();

        RowIdConflictChecker checker =
                detection.createRowIdConflictChecker(
                        mock(SchemaManager.class),
                        Arrays.asList(
                                manifestEntry(DELETE, "deleted", 10L, new Range(10, 19)),
                                manifestEntry(ADD, "added", 30L, new Range(30, 39)),
                                manifestEntry(DELETE, "dedicated.blob", 50L, new Range(50, 59)),
                                manifestEntry(
                                        DELETE, "dedicated.vector.data", 70L, new Range(70, 79))),
                        Snapshot.CommitKind.COMPACT);
        assertThat(checker).isNotNull();
        assertThat(
                        checker.conflictsWith(
                                manifestEntry(ADD, "historical", 15L, new Range(15, 24)).file()))
                .isTrue();
        assertThat(
                        checker.conflictsWith(
                                manifestEntry(ADD, "historical", 35L, new Range(35, 44)).file()))
                .isFalse();
        assertThat(
                        checker.conflictsWith(
                                manifestEntry(ADD, "historical", 55L, new Range(55, 64)).file()))
                .isFalse();
        assertThat(
                        checker.conflictsWith(
                                manifestEntry(ADD, "historical", 75L, new Range(75, 84)).file()))
                .isFalse();

        detection.setRowIdCheckFromSnapshot(1L);
        assertThat(detection.shouldCheckRowIdFromSnapshot(Snapshot.CommitKind.APPEND)).isTrue();
        assertThat(detection.shouldCheckRowIdFromSnapshot(Snapshot.CommitKind.COMPACT)).isTrue();
        assertThat(detection.shouldCheckHistoricalRowIdEntry(FileKind.ADD)).isTrue();
        assertThat(detection.shouldCheckHistoricalRowIdEntry(FileKind.DELETE)).isTrue();
        assertThat(
                        detection.createRowIdConflictChecker(
                                mock(SchemaManager.class),
                                Collections.singletonList(manifestEntry(ADD, "added", null, null)),
                                Snapshot.CommitKind.APPEND))
                .isInstanceOf(RowIdColumnConflictChecker.class);

        detection.setRowIdCheckFromSnapshot(null);
        assertThat(detection.shouldCheckRowIdFromSnapshot(Snapshot.CommitKind.APPEND)).isFalse();
        assertThat(detection.shouldCheckRowIdFromSnapshot(Snapshot.CommitKind.COMPACT)).isFalse();
    }

    @Test
    void testMaterializeRowIdCheckSkipsCompactSnapshotsAndHistoricalDeletes() {
        CommitScanner scanner = mock(CommitScanner.class);
        SnapshotManager snapshotManager = mock(SnapshotManager.class);
        DataEvolutionConflictDetection detection =
                (DataEvolutionConflictDetection)
                        createConflictDetection(scanner, true, false, false, snapshotManager);
        detection.setRowIdCheckFromSnapshotForMaterializeDvCompaction(1L);

        Snapshot checkSnapshot = mock(Snapshot.class);
        Snapshot compactSnapshot = mock(Snapshot.class);
        Snapshot appendSnapshot = mock(Snapshot.class);
        Snapshot latestSnapshot = mock(Snapshot.class);
        when(checkSnapshot.nextRowId()).thenReturn(20L);
        when(compactSnapshot.commitKind()).thenReturn(Snapshot.CommitKind.COMPACT);
        when(appendSnapshot.commitKind()).thenReturn(Snapshot.CommitKind.APPEND);
        when(latestSnapshot.id()).thenReturn(3L);
        when(latestSnapshot.commitUser()).thenReturn("other-user");
        when(snapshotManager.snapshot(1)).thenReturn(checkSnapshot);
        when(snapshotManager.snapshot(2)).thenReturn(compactSnapshot);
        when(snapshotManager.snapshot(3)).thenReturn(appendSnapshot);

        ManifestEntry historicalDelete =
                manifestEntry(DELETE, "historical", 10L, new Range(10, 19));
        ManifestEntry historicalAdd = manifestEntry(ADD, "non-conflicting", 10L, new Range(10, 19));
        when(scanner.readIncrementalEntries(appendSnapshot, Collections.emptyList()))
                .thenReturn(Arrays.asList(historicalDelete, historicalAdd));
        RowIdConflictChecker checker = mock(RowIdConflictChecker.class);
        when(checker.isEmpty()).thenReturn(false);
        when(checker.conflictsWith(historicalDelete.file())).thenReturn(true);
        when(checker.conflictsWith(historicalAdd.file())).thenReturn(false);

        assertThat(
                        detection.checkConflicts(
                                latestSnapshot,
                                Collections.emptyList(),
                                Collections.emptyList(),
                                Collections.emptyList(),
                                checker,
                                Snapshot.CommitKind.COMPACT))
                .isEmpty();
        verify(scanner, never()).readIncrementalEntries(compactSnapshot, Collections.emptyList());
        verify(scanner).readIncrementalEntries(appendSnapshot, Collections.emptyList());
        verify(checker, never()).conflictsWith(historicalDelete.file());
        verify(checker).conflictsWith(historicalAdd.file());
    }

    @Test
    void testChangedPartitionsIncludesGlobalIndexFiles() {
        BinaryRow partition = BinaryRow.singleColumn(1);

        assertThat(
                        ManifestEntryChanges.changedPartitions(
                                Collections.emptyList(),
                                Collections.singletonList(
                                        createGlobalIndexEntry("idx", ADD, partition, 0, 99))))
                .containsExactly(partition);
    }

    @Test
    void testCheckRowIdExistenceNoConflict() {
        DataEvolutionConflictDetection detection = createConflictDetection();

        List<SimpleFileEntry> baseEntries = new ArrayList<>();
        baseEntries.add(createFileEntryWithRowId("f1", ADD, 0L, 100L));

        List<SimpleFileEntry> deltaEntries = new ArrayList<>();
        deltaEntries.add(createFileEntryWithRowId("p1", ADD, 0L, 100L));

        assertThat(
                        detection.checkRowIdExistence(
                                baseEntries, deltaEntries, 100L, Snapshot.CommitKind.APPEND))
                .isEmpty();
    }

    @Test
    void testCheckRowIdExistenceBaseFileRemoved() {
        DataEvolutionConflictDetection detection = createConflictDetection();

        List<SimpleFileEntry> baseEntries = new ArrayList<>();

        List<SimpleFileEntry> deltaEntries = new ArrayList<>();
        deltaEntries.add(createFileEntryWithRowId("p1", ADD, 0L, 100L));

        Optional<RuntimeException> result =
                detection.checkRowIdExistence(
                        baseEntries, deltaEntries, 100L, Snapshot.CommitKind.APPEND);
        assertThat(result).isPresent();
        assertThat(result.get())
                .isInstanceOf(RowIdExistenceConflictException.class)
                .hasMessageContaining("Row ID existence conflict");
    }

    @ParameterizedTest
    @EnumSource(
            value = Snapshot.CommitKind.class,
            names = {"APPEND", "OVERWRITE"})
    void testMaterializedTableRefreshImportsRowIds(Snapshot.CommitKind kind) {
        DataEvolutionConflictDetection detection = createConflictDetection();
        Snapshot latest = mock(Snapshot.class);
        when(latest.commitUser()).thenReturn("previous-writer");
        when(latest.nextRowId()).thenReturn(20L);
        List<SimpleFileEntry> base =
                Collections.singletonList(createFileEntryWithRowId("current", ADD, 10L, 10L));
        SimpleFileEntry imported = createFileEntryWithRowId("imported", ADD, 0L, 10L);
        List<SimpleFileEntry> additions = Collections.singletonList(imported);

        assertThat(
                        detection.checkConflicts(
                                latest, base, additions, Collections.emptyList(), null, kind))
                .hasValueSatisfying(
                        e -> assertThat(e).isInstanceOf(RowIdExistenceConflictException.class));

        detection.setMaterializedTableRefresh(true);
        assertThat(
                        detection.checkConflicts(
                                latest, base, additions, Collections.emptyList(), null, kind))
                .isEmpty();
        assertThat(
                        detection.checkConflicts(
                                latest,
                                base,
                                additions,
                                Collections.emptyList(),
                                null,
                                Snapshot.CommitKind.COMPACT))
                .hasValueSatisfying(
                        e -> assertThat(e).isInstanceOf(RowIdExistenceConflictException.class));

        assertThat(
                        detection.checkConflicts(
                                latest,
                                base,
                                Arrays.asList(
                                        imported,
                                        createFileEntryWithRowId("overlapping", ADD, 5L, 10L)),
                                Collections.emptyList(),
                                null,
                                kind))
                .hasValueSatisfying(
                        e ->
                                assertThat(e)
                                        .isInstanceOf(
                                                DataEvolutionRowRangeConflictException.class));
    }

    @Test
    void testCheckRowIdExistenceBaseFileRewritten() {
        DataEvolutionConflictDetection detection = createConflictDetection();

        List<SimpleFileEntry> baseEntries = new ArrayList<>();
        baseEntries.add(createFileEntryWithRowId("f2", ADD, 0L, 200L));

        List<SimpleFileEntry> deltaEntries = new ArrayList<>();
        deltaEntries.add(createFileEntryWithRowId("p1", ADD, 0L, 100L));

        Optional<RuntimeException> result =
                detection.checkRowIdExistence(
                        baseEntries, deltaEntries, 200L, Snapshot.CommitKind.APPEND);
        assertThat(result).isPresent();
        assertThat(result.get())
                .isInstanceOf(RowIdExistenceConflictException.class)
                .hasMessageContaining("Row ID existence conflict");
    }

    @Test
    void testCheckRowIdExistenceNormalFileRejectsAdjacentDataFiles() {
        DataEvolutionConflictDetection detection = createConflictDetection();

        List<SimpleFileEntry> baseEntries = new ArrayList<>();
        baseEntries.add(createFileEntryWithRowId("f1", ADD, 0L, 2L));
        baseEntries.add(createFileEntryWithRowId("f2", ADD, 2L, 2L));

        List<SimpleFileEntry> deltaEntries = new ArrayList<>();
        deltaEntries.add(createFileEntryWithRowId("p1", ADD, 0L, 4L));

        Optional<RuntimeException> result =
                detection.checkRowIdExistence(
                        baseEntries, deltaEntries, 4L, Snapshot.CommitKind.APPEND);
        assertThat(result).isPresent();
        assertThat(result.get().getMessage()).contains("Row ID existence conflict");
    }

    @Test
    void testCheckRowIdExistenceDedicatedFileCoveredByDataFiles() {
        DataEvolutionConflictDetection detection = createConflictDetection();

        List<SimpleFileEntry> baseEntries = new ArrayList<>();
        baseEntries.add(createFileEntryWithRowId("f1", ADD, 0L, 4L));

        List<SimpleFileEntry> deltaEntries = new ArrayList<>();
        deltaEntries.add(createFileEntryWithRowId("p1.blob", ADD, 0L, 2L));

        assertThat(
                        detection.checkRowIdExistence(
                                baseEntries, deltaEntries, 4L, Snapshot.CommitKind.APPEND))
                .isEmpty();
    }

    @Test
    void testCheckRowIdExistenceDedicatedFileRejectsAdjacentDataFiles() {
        DataEvolutionConflictDetection detection = createConflictDetection();

        List<SimpleFileEntry> baseEntries = new ArrayList<>();
        baseEntries.add(createFileEntryWithRowId("f1", ADD, 0L, 2L));
        baseEntries.add(createFileEntryWithRowId("f2", ADD, 2L, 2L));

        List<SimpleFileEntry> deltaEntries = new ArrayList<>();
        deltaEntries.add(createFileEntryWithRowId("p1.blob", ADD, 0L, 4L));

        Optional<RuntimeException> result =
                detection.checkRowIdExistence(
                        baseEntries, deltaEntries, 4L, Snapshot.CommitKind.APPEND);
        assertThat(result).isPresent();
        assertThat(result.get().getMessage()).contains("Row ID existence conflict");
    }

    @Test
    void testCheckRowIdExistenceDedicatedFileRejectsRangeNotCoveredByOneDataFile() {
        DataEvolutionConflictDetection detection = createConflictDetection();

        List<SimpleFileEntry> baseEntries = new ArrayList<>();
        baseEntries.add(createFileEntryWithRowId("f1", ADD, 0L, 2L));

        List<SimpleFileEntry> deltaEntries = new ArrayList<>();
        deltaEntries.add(createFileEntryWithRowId("p1.blob", ADD, 0L, 3L));

        Optional<RuntimeException> result =
                detection.checkRowIdExistence(
                        baseEntries, deltaEntries, 3L, Snapshot.CommitKind.APPEND);
        assertThat(result).isPresent();
        assertThat(result.get().getMessage()).contains("Row ID existence conflict");
    }

    @Test
    void testCheckRowIdExistenceDedicatedFileIgnoresBaseDedicatedFiles() {
        DataEvolutionConflictDetection detection = createConflictDetection();

        List<SimpleFileEntry> baseEntries = new ArrayList<>();
        baseEntries.add(createFileEntryWithRowId("old.blob", ADD, 0L, 2L));

        List<SimpleFileEntry> deltaEntries = new ArrayList<>();
        deltaEntries.add(createFileEntryWithRowId("p1.blob", ADD, 0L, 2L));

        Optional<RuntimeException> result =
                detection.checkRowIdExistence(
                        baseEntries, deltaEntries, 2L, Snapshot.CommitKind.APPEND);
        assertThat(result).isPresent();
        assertThat(result.get().getMessage()).contains("Row ID existence conflict");
    }

    @Test
    void testCheckRowIdExistenceSkipsNewlyAppendedFiles() {
        DataEvolutionConflictDetection detection = createConflictDetection();

        // nextRowId=100: files with firstRowId >= 100 are newly appended, not references
        List<SimpleFileEntry> baseEntries = new ArrayList<>();
        baseEntries.add(createFileEntryWithRowId("f1", ADD, 0L, 100L));

        List<SimpleFileEntry> deltaEntries = new ArrayList<>();
        // partial-column update referencing existing rows (firstRowId=0 < nextRowId=100)
        deltaEntries.add(createFileEntryWithRowId("p1", ADD, 0L, 100L));
        // newly appended file (firstRowId=100 >= nextRowId=100), should be skipped
        deltaEntries.add(createFileEntryWithRowId("new1", ADD, 100L, 50L));

        assertThat(
                        detection.checkRowIdExistence(
                                baseEntries, deltaEntries, 100L, Snapshot.CommitKind.APPEND))
                .isEmpty();
    }

    @Test
    void testCheckRowIdExistenceSkipsNonPreAssigned() {
        DataEvolutionConflictDetection detection = createConflictDetection();

        List<SimpleFileEntry> baseEntries = new ArrayList<>();

        List<SimpleFileEntry> deltaEntries = new ArrayList<>();
        deltaEntries.add(createFileEntry("f1", ADD));

        assertThat(
                        detection.checkRowIdExistence(
                                baseEntries, deltaEntries, 100L, Snapshot.CommitKind.APPEND))
                .isEmpty();
    }

    @Test
    void testCheckRowIdExistenceSkipsDeleteEntries() {
        DataEvolutionConflictDetection detection = createConflictDetection();

        List<SimpleFileEntry> baseEntries = new ArrayList<>();

        List<SimpleFileEntry> deltaEntries = new ArrayList<>();
        deltaEntries.add(createFileEntryWithRowId("f1", DELETE, 0L, 100L));

        assertThat(
                        detection.checkRowIdExistence(
                                baseEntries, deltaEntries, 100L, Snapshot.CommitKind.APPEND))
                .isEmpty();
    }

    @Test
    void testCheckRowIdExistenceRejectsStaleDeleteAfterReassign() {
        DataEvolutionConflictDetection detection = createConflictDetection();

        List<SimpleFileEntry> baseEntries =
                Collections.singletonList(createFileEntryWithRowId("f1", ADD, 100L, 10L));
        List<SimpleFileEntry> deltaEntries =
                Collections.singletonList(createFileEntryWithRowId("f1", DELETE, 0L, 10L));

        Optional<RuntimeException> result =
                detection.checkConflicts(
                        snapshot(1),
                        baseEntries,
                        deltaEntries,
                        Collections.emptyList(),
                        null,
                        Snapshot.CommitKind.APPEND);

        assertThat(result).isPresent();
        assertThat(result.get())
                .isInstanceOf(RowIdExistenceConflictException.class)
                .hasMessageContaining("DELETE for file 'f1'")
                .hasMessageContaining("firstRowId=0, rowCount=10")
                .hasMessageContaining("firstRowId=100, rowCount=10");
    }

    @Test
    void testCheckRowIdExistenceRejectsStaleDeleteWithDifferentRowCount() {
        DataEvolutionConflictDetection detection = createConflictDetection();

        List<SimpleFileEntry> baseEntries =
                Collections.singletonList(createFileEntryWithRowId("f1", ADD, 0L, 20L));
        List<SimpleFileEntry> deltaEntries =
                Collections.singletonList(createFileEntryWithRowId("f1", DELETE, 0L, 10L));

        Optional<RuntimeException> result =
                detection.checkConflicts(
                        snapshot(1),
                        baseEntries,
                        deltaEntries,
                        Collections.emptyList(),
                        null,
                        Snapshot.CommitKind.APPEND);

        assertThat(result).isPresent();
        assertThat(result.get()).isInstanceOf(RowIdExistenceConflictException.class);
    }

    @Test
    void testCheckRowIdExistenceAllowsDeleteWithCurrentAssignment() {
        DataEvolutionConflictDetection detection = createConflictDetection();

        List<SimpleFileEntry> baseEntries =
                Collections.singletonList(createFileEntryWithRowId("f1", ADD, 100L, 10L));
        List<SimpleFileEntry> deltaEntries =
                Collections.singletonList(createFileEntryWithRowId("f1", DELETE, 100L, 10L));

        assertThat(
                        detection.checkConflicts(
                                snapshot(1),
                                baseEntries,
                                deltaEntries,
                                Collections.emptyList(),
                                null,
                                Snapshot.CommitKind.APPEND))
                .isEmpty();
    }

    @Test
    void testCheckRowIdExistenceSkipsWhenNextRowIdNull() {
        DataEvolutionConflictDetection detection = createConflictDetection();

        List<SimpleFileEntry> baseEntries = new ArrayList<>();
        List<SimpleFileEntry> deltaEntries = new ArrayList<>();
        deltaEntries.add(createFileEntryWithRowId("p1", ADD, 0L, 100L));

        assertThat(
                        detection.checkRowIdExistence(
                                baseEntries, deltaEntries, null, Snapshot.CommitKind.APPEND))
                .isEmpty();
    }

    @Test
    void testCheckRowIdExistenceCompactAllowsAdjacentNormalRanges() {
        DataEvolutionConflictDetection detection = createConflictDetection();

        List<SimpleFileEntry> baseEntries =
                Arrays.asList(
                        createFileEntryWithRowId("f1", ADD, 0L, 2L),
                        createFileEntryWithRowId("f2", ADD, 2L, 2L));
        List<SimpleFileEntry> deltaEntries =
                Collections.singletonList(createFileEntryWithRowId("compacted", ADD, 0L, 4L));

        assertThat(
                        detection.checkRowIdExistence(
                                baseEntries, deltaEntries, 4L, Snapshot.CommitKind.COMPACT))
                .isEmpty();
    }

    @Test
    void testCheckRowIdExistenceCompactAllowsBlobAcrossAdjacentNormalRanges() {
        DataEvolutionConflictDetection detection = createConflictDetection();

        List<SimpleFileEntry> baseEntries =
                Arrays.asList(
                        createFileEntryWithRowId("f1", ADD, 0L, 2L),
                        createFileEntryWithRowId("f2", ADD, 2L, 2L));
        List<SimpleFileEntry> deltaEntries =
                Collections.singletonList(createFileEntryWithRowId("compacted.blob", ADD, 0L, 4L));

        assertThat(
                        detection.checkRowIdExistence(
                                baseEntries, deltaEntries, 4L, Snapshot.CommitKind.COMPACT))
                .isEmpty();
    }

    @Test
    void testCheckRowIdExistenceCompactRejectsStaleRangeAfterReassign() {
        DataEvolutionConflictDetection detection = createConflictDetection();

        List<SimpleFileEntry> baseEntries =
                Arrays.asList(
                        createFileEntryWithRowId("f1", ADD, 10L, 2L),
                        createFileEntryWithRowId("f2", ADD, 12L, 2L));
        List<SimpleFileEntry> deltaEntries =
                Collections.singletonList(createFileEntryWithRowId("compacted", ADD, 0L, 4L));

        Optional<RuntimeException> result =
                detection.checkConflicts(
                        snapshot(1),
                        baseEntries,
                        deltaEntries,
                        Collections.emptyList(),
                        null,
                        Snapshot.CommitKind.COMPACT);
        assertThat(result).isPresent();
        assertThat(result.get()).hasMessageContaining("Row ID existence conflict");
    }

    @Test
    void testCheckRowIdExistenceCompactDoesNotMergeAcrossPartitions() {
        DataEvolutionConflictDetection detection = createConflictDetection();
        BinaryRow partition0 = BinaryRow.singleColumn(0);
        BinaryRow partition1 = BinaryRow.singleColumn(1);

        List<SimpleFileEntry> baseEntries =
                Arrays.asList(
                        createFileEntryWithRowId("f1", ADD, partition0, 0, 0L, 2L),
                        createFileEntryWithRowId("f2", ADD, partition1, 0, 2L, 2L));
        List<SimpleFileEntry> deltaEntries =
                Collections.singletonList(
                        createFileEntryWithRowId("compacted", ADD, partition0, 0, 0L, 4L));

        Optional<RuntimeException> result =
                detection.checkRowIdExistence(
                        baseEntries, deltaEntries, 4L, Snapshot.CommitKind.COMPACT);
        assertThat(result).isPresent();
        assertThat(result.get()).hasMessageContaining("Row ID existence conflict");
    }

    @Test
    void testCheckRowIdRangeConflictsUsesRetryableExceptionForDataFiles() throws Exception {
        DataEvolutionConflictDetection detection = createConflictDetection();

        Optional<RuntimeException> exception =
                detection.checkConflicts(
                        snapshot(1),
                        Arrays.asList(
                                createFileEntryWithRowId("f1", ADD, 0L, 2L),
                                createFileEntryWithRowId("f2", ADD, 2L, 2L)),
                        Collections.singletonList(
                                createFileEntryWithRowId("compacted", ADD, 0L, 4L)),
                        Collections.emptyList(),
                        null,
                        Snapshot.CommitKind.COMPACT);

        assertThat(exception).isPresent();
        assertThat(exception.get())
                .isInstanceOf(DataEvolutionRowRangeConflictException.class)
                .hasMessageContaining("partition=<non-partitioned>");
        DataEvolutionRowRangeConflictException conflict =
                (DataEvolutionRowRangeConflictException) exception.get();
        assertThat(conflict.conflictingFiles())
                .contains(createFileEntryWithRowId("compacted", ADD, 0L, 4L).identifier());
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (ObjectOutputStream output = new ObjectOutputStream(bytes)) {
            output.writeObject(conflict);
        }
        try (ObjectInputStream input =
                new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
            DataEvolutionRowRangeConflictException restored =
                    (DataEvolutionRowRangeConflictException) input.readObject();
            assertThat(restored.conflictingFiles())
                    .containsExactlyElementsOf(conflict.conflictingFiles());
        }
    }

    @Test
    void testCheckRowIdRangeConflictsReportsDedicatedFileSpanningDataFiles() {
        DataEvolutionConflictDetection detection = createConflictDetection();

        Optional<RuntimeException> exception =
                detection.checkConflicts(
                        snapshot(1),
                        Arrays.asList(
                                createFileEntryWithRowId("f1", ADD, 0L, 2L),
                                createFileEntryWithRowId("f2", ADD, 2L, 2L)),
                        Collections.singletonList(createFileEntryWithRowId("p1.blob", ADD, 0L, 4L)),
                        Collections.emptyList(),
                        null,
                        Snapshot.CommitKind.COMPACT);

        assertThat(exception).isPresent();
        assertThat(exception.get())
                .isNotInstanceOf(DataEvolutionRowRangeConflictException.class)
                .hasMessageContaining("partition=<non-partitioned>")
                .hasMessageContaining("dedicated file")
                .hasMessageContaining("p1.blob")
                .hasMessageContaining("spans multiple data file ranges")
                .hasMessageContaining("f1")
                .hasMessageContaining("f2");
    }

    @ParameterizedTest
    @ValueSource(strings = {"compacted", "p1.blob", "p1.vector.data"})
    void testRowRangeConflictEntriesShowPartitions(String fileName) {
        // Cover overlapping data files and dedicated blob/vector files spanning adjacent ranges.
        BinaryRow partition = BinaryRow.singleColumn(12);
        FileStorePathFactory pathFactory = mock(FileStorePathFactory.class);
        when(pathFactory.getPartitionString(partition)).thenReturn("hr=12/");
        DataEvolutionConflictDetection detection =
                new DataEvolutionConflictDetection(
                        "test-table",
                        "test-user",
                        RowType.of(new DataType[] {new IntType()}, new String[] {"hr"}),
                        pathFactory,
                        BucketMode.HASH_FIXED,
                        false,
                        false,
                        null,
                        null,
                        null);

        Optional<RuntimeException> exception =
                detection.checkConflicts(
                        snapshot(1),
                        Arrays.asList(
                                createFileEntryWithRowId("f1", ADD, partition, 0, 0L, 2L),
                                createFileEntryWithRowId("f2", ADD, partition, 0, 2L, 2L)),
                        Collections.singletonList(
                                createFileEntryWithRowId(fileName, ADD, partition, 0, 0L, 4L)),
                        Collections.emptyList(),
                        null,
                        Snapshot.CommitKind.COMPACT);

        assertThat(exception).isPresent();
        assertThat(exception.get())
                .hasMessageContaining("partition=hr=12/")
                .hasMessageNotContaining("partition=org.apache.paimon.data.BinaryRow@")
                .hasMessageContaining("fileName=f1")
                .hasMessageContaining("fileName=f2")
                .hasMessageContaining("fileName=" + fileName)
                .hasMessageContaining("rowCount=4")
                .hasMessageContaining("firstRowId=0");
    }

    @Test
    void testCheckRowIdRangeConflictsRejectsOverlappingNormalFiles() {
        DataEvolutionConflictDetection detection = createConflictDetection();

        Optional<RuntimeException> exception =
                detection.checkConflicts(
                        snapshot(1),
                        Collections.singletonList(createFileEntryWithRowId("base", ADD, 0L, 5L)),
                        Collections.singletonList(
                                createFileEntryWithRowId("compacted", ADD, 2L, 2L)),
                        Collections.emptyList(),
                        null,
                        Snapshot.CommitKind.COMPACT);

        assertThat(exception).isPresent();
        assertThat(exception.get())
                .hasMessageContaining("multiple 'MERGE INTO' and 'COMPACT' operations")
                .hasMessageContaining("base")
                .hasMessageContaining("compacted");
    }

    @Test
    void testCheckRowIdRangeConflictsAllowsAdjacentDataFiles() {
        DataEvolutionConflictDetection detection = createConflictDetection();

        Optional<RuntimeException> exception =
                detection.checkConflicts(
                        snapshot(1),
                        Arrays.asList(
                                createFileEntryWithRowId("f1", ADD, 0L, 2L),
                                createFileEntryWithRowId("f2", ADD, 2L, 2L)),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        null,
                        Snapshot.CommitKind.COMPACT);

        assertThat(exception).isEmpty();
    }

    @Test
    void testCheckRowIdRangeConflictsAllowsDedicatedFileCoveredByOneDataFile() {
        DataEvolutionConflictDetection detection = createConflictDetection();

        Optional<RuntimeException> exception =
                detection.checkConflicts(
                        snapshot(1),
                        Collections.singletonList(createFileEntryWithRowId("f1", ADD, 0L, 4L)),
                        Collections.singletonList(createFileEntryWithRowId("p1.blob", ADD, 1L, 2L)),
                        Collections.emptyList(),
                        null,
                        Snapshot.CommitKind.COMPACT);

        assertThat(exception).isEmpty();
    }

    private SimpleFileEntry createFileEntryWithRowId(
            String fileName, FileKind kind, long firstRowId, long rowCount) {
        return createFileEntryWithRowId(fileName, kind, EMPTY_ROW, 0, firstRowId, rowCount);
    }

    private SimpleFileEntry createFileEntryWithRowId(
            String fileName,
            FileKind kind,
            BinaryRow partition,
            int bucket,
            long firstRowId,
            long rowCount) {
        return new SimpleFileEntry(
                kind,
                partition,
                bucket,
                1,
                0,
                fileName,
                Collections.emptyList(),
                null,
                EMPTY_ROW,
                EMPTY_ROW,
                null,
                rowCount,
                firstRowId);
    }

    @Test
    void testCheckGlobalIndexRowIdExistenceNoConflict() {
        DataEvolutionConflictDetection detection = createConflictDetection();

        Optional<RuntimeException> exception =
                detection.checkConflicts(
                        snapshot(1),
                        Arrays.asList(
                                createFileEntryWithRowId("f1", ADD, 0L, 100L),
                                createFileEntryWithRowId("f2", ADD, 100L, 50L)),
                        Collections.emptyList(),
                        Collections.singletonList(
                                createGlobalIndexEntry("idx", ADD, BinaryRow.EMPTY_ROW, 0, 149)),
                        null,
                        Snapshot.CommitKind.APPEND);

        assertThat(exception).isNotPresent();
    }

    @Test
    void testCentroidIndexChecksContiguousSourceRange() {
        byte[] meta = CentroidIndexMeta.router(new ResultEntry("model", 0, null), 2).meta();
        IndexManifestEntry index = centroidRouter("first", 10, 19, 1, meta);
        List<SimpleFileEntry> data =
                Arrays.asList(
                        createFileEntryWithRowId("a", ADD, 10L, 10L),
                        createFileEntryWithRowId("b", ADD, 100L, 10L));
        assertThat(
                        createConflictDetection()
                                .checkConflicts(
                                        snapshot(1),
                                        data,
                                        Collections.emptyList(),
                                        Collections.singletonList(index),
                                        null,
                                        Snapshot.CommitKind.APPEND))
                .isNotPresent();
        assertThat(
                        createConflictDetection()
                                .checkConflicts(
                                        snapshot(1),
                                        data.subList(1, 2),
                                        Collections.emptyList(),
                                        Collections.singletonList(index),
                                        null,
                                        Snapshot.CommitKind.APPEND))
                .isPresent();

        Snapshot concurrent = snapshot(2);
        SnapshotManager snapshots = mock(SnapshotManager.class);
        when(snapshots.snapshot(2)).thenReturn(concurrent);
        CommitScanner scanner = mock(CommitScanner.class);
        TableSchema schema =
                TableSchema.create(
                        0,
                        new Schema.Builder()
                                .column("label", new IntType())
                                .column("v", new IntType())
                                .build());
        when(scanner.schema(0)).thenReturn(schema);
        ManifestEntry updated = manifestEntry(ADD, "updated", 10L, new Range(10, 19));
        when(updated.partition()).thenReturn(BinaryRow.EMPTY_ROW);
        when(updated.file().writeCols()).thenReturn(Collections.singletonList("v"));
        when(scanner.readIncrementalEntries(
                        concurrent, Collections.singletonList(BinaryRow.EMPTY_ROW)))
                .thenReturn(Collections.singletonList(updated));
        ConflictDetection detection =
                createConflictDetection(scanner, true, false, false, snapshots);
        assertThat(
                        detection.checkConflicts(
                                concurrent,
                                data,
                                Collections.emptyList(),
                                Collections.singletonList(index),
                                null,
                                Snapshot.CommitKind.APPEND))
                .hasValueSatisfying(
                        error -> assertThat(error).hasMessageContaining("source rows changed"));
        when(updated.file().writeCols()).thenReturn(Collections.singletonList("label"));
        assertThat(
                        detection.checkConflicts(
                                concurrent,
                                data,
                                Collections.emptyList(),
                                Collections.singletonList(index),
                                null,
                                Snapshot.CommitKind.APPEND))
                .isEmpty();
        IndexManifestEntry bitmapIndex = centroidRouter("first", 10, 19, 1, meta, 0);
        assertThat(
                        detection.checkConflicts(
                                concurrent,
                                data,
                                Collections.emptyList(),
                                Collections.singletonList(bitmapIndex),
                                null,
                                Snapshot.CommitKind.APPEND))
                .hasValueSatisfying(
                        error -> assertThat(error).hasMessageContaining("source rows changed"));
        // A second router starts at snapshot 2. The change in its interval in that
        // snapshot is already included in its training data. Both are active in snapshot 3.
        IndexManifestEntry second = centroidRouter("second", 100, 109, 2, meta);
        ManifestEntry appended = manifestEntry(ADD, "appended", 100L, new Range(100, 109));
        when(appended.partition()).thenReturn(BinaryRow.EMPTY_ROW);
        when(appended.file().writeCols()).thenReturn(null);
        List<BinaryRow> partitions = Collections.singletonList(BinaryRow.EMPTY_ROW);
        when(scanner.readIncrementalEntries(concurrent, partitions))
                .thenReturn(Collections.singletonList(appended));
        Snapshot latest = snapshot(3);
        when(snapshots.snapshot(3)).thenReturn(latest);
        assertThat(
                        detection.checkConflicts(
                                latest,
                                data,
                                Collections.emptyList(),
                                Arrays.asList(index, second),
                                null,
                                Snapshot.CommitKind.APPEND))
                .isNotPresent();
        verify(scanner, times(4)).readIncrementalEntries(concurrent, partitions);
        verify(scanner).readIncrementalEntries(latest, partitions);

        when(scanner.readIncrementalEntries(latest, partitions))
                .thenReturn(Collections.singletonList(appended));
        assertThat(
                        detection.checkConflicts(
                                latest,
                                data,
                                Collections.emptyList(),
                                Arrays.asList(index, second),
                                null,
                                Snapshot.CommitKind.APPEND))
                .hasValueSatisfying(
                        error -> assertThat(error).hasMessageContaining("source rows changed"));
    }

    @Test
    void testCentroidIndexAllowsRowPreservingCompaction() throws Exception {
        byte[] meta = CentroidIndexMeta.router(new ResultEntry("model", 0, null), 2).meta();
        IndexManifestEntry index = centroidRouter("router", 0, 19, 1, meta);
        List<SimpleFileEntry> data =
                Collections.singletonList(createFileEntryWithRowId("merged", ADD, 0L, 20L));
        List<BinaryRow> partitions = Collections.singletonList(BinaryRow.EMPTY_ROW);

        TableSchema schema =
                TableSchema.create(
                        0,
                        new Schema.Builder()
                                .column("label", new IntType())
                                .column("v", new IntType())
                                .build());

        Snapshot snap1 = snapshot(1, Snapshot.CommitKind.APPEND, 20L, null);
        Snapshot snap2Compact = snapshot(2, Snapshot.CommitKind.COMPACT, 20L, null);
        SnapshotManager snapshots = mock(SnapshotManager.class);
        when(snapshots.tryGetSnapshot(1)).thenReturn(snap1);
        when(snapshots.snapshot(2)).thenReturn(snap2Compact);

        CommitScanner scanner = mock(CommitScanner.class);
        when(scanner.schema(0)).thenReturn(schema);

        ManifestEntry deleted1 = compactManifestEntry(DELETE, "f1", 0L, 9L, FileSource.APPEND, 1L);
        ManifestEntry deleted2 =
                compactManifestEntry(DELETE, "f2", 10L, 19L, FileSource.APPEND, 1L);
        ManifestEntry added = compactManifestEntry(ADD, "merged", 0L, 19L, FileSource.COMPACT, 1L);
        when(scanner.readIncrementalEntries(snap2Compact, partitions))
                .thenReturn(Arrays.asList(deleted1, deleted2, added));

        ConflictDetection detection =
                createConflictDetection(scanner, true, false, false, snapshots);
        assertThat(
                        detection.checkConflicts(
                                snap2Compact,
                                data,
                                Collections.emptyList(),
                                Collections.singletonList(index),
                                null,
                                Snapshot.CommitKind.APPEND))
                .isNotPresent();

        // Non-indexed column update at snapshot 2 followed by row-preserving compaction at snapshot
        // 3 should also be allowed.
        Snapshot snap2UpdateLabel = snapshot(2, Snapshot.CommitKind.APPEND, 20L, null);
        Snapshot snap3Compact = snapshot(3, Snapshot.CommitKind.COMPACT, 20L, null);
        when(snapshots.snapshot(2)).thenReturn(snap2UpdateLabel);
        when(snapshots.snapshot(3)).thenReturn(snap3Compact);
        ManifestEntry labelUpdate = manifestEntry(ADD, "label-upd", 0L, new Range(0, 19));
        when(labelUpdate.partition()).thenReturn(BinaryRow.EMPTY_ROW);
        when(labelUpdate.file().writeCols()).thenReturn(Collections.singletonList("label"));
        when(scanner.readIncrementalEntries(snap2UpdateLabel, partitions))
                .thenReturn(Collections.singletonList(labelUpdate));
        ManifestEntry mergedAfterLabel =
                compactManifestEntry(ADD, "merged-3", 0L, 19L, FileSource.COMPACT, 2L);
        when(scanner.readIncrementalEntries(snap3Compact, partitions))
                .thenReturn(Arrays.asList(deleted1, deleted2, mergedAfterLabel));

        assertThat(
                        detection.checkConflicts(
                                snap3Compact,
                                data,
                                Collections.emptyList(),
                                Collections.singletonList(index),
                                null,
                                Snapshot.CommitKind.APPEND))
                .isNotPresent();

        // Indexed column update at snapshot 2 followed by compaction at snapshot 3 must still fail.
        when(labelUpdate.file().writeCols()).thenReturn(Collections.singletonList("v"));
        assertThat(
                        detection.checkConflicts(
                                snap3Compact,
                                data,
                                Collections.emptyList(),
                                Collections.singletonList(index),
                                null,
                                Snapshot.CommitKind.APPEND))
                .hasValueSatisfying(
                        error -> assertThat(error).hasMessageContaining("source rows changed"));
    }

    @Test
    void testCentroidIndexRejectsNonRowPreservingCompaction() throws Exception {
        byte[] meta = CentroidIndexMeta.router(new ResultEntry("model", 0, null), 2).meta();
        IndexManifestEntry index = centroidRouter("router", 0, 19, 1, meta);
        List<SimpleFileEntry> data =
                Collections.singletonList(createFileEntryWithRowId("merged", ADD, 0L, 20L));
        List<BinaryRow> partitions = Collections.singletonList(BinaryRow.EMPTY_ROW);

        TableSchema schema =
                TableSchema.create(
                        0,
                        new Schema.Builder()
                                .column("label", new IntType())
                                .column("v", new IntType())
                                .build());

        Snapshot snap1 = snapshot(1, Snapshot.CommitKind.APPEND, 20L, null);
        ManifestEntry deleted = compactManifestEntry(DELETE, "f1", 0L, 19L, FileSource.APPEND, 1L);
        ManifestEntry added = compactManifestEntry(ADD, "merged", 0L, 19L, FileSource.COMPACT, 1L);

        // 1. Compaction allocating new row IDs (e.g. range sort or materialized deletion).
        Snapshot nextRowIdChanged = snapshot(2, Snapshot.CommitKind.COMPACT, 40L, null);
        assertCentroidCompactConflict(
                snap1,
                nextRowIdChanged,
                schema,
                data,
                index,
                partitions,
                Arrays.asList(deleted, added));

        // 2. Compaction with a reassignment plan property.
        Map<String, String> planProperties = new LinkedHashMap<>();
        planProperties.put(SerializationAssignment.REASSIGN_SNAPSHOT_ID, "2");
        planProperties.put(SerializationAssignment.PLAN_FILE_PROPERTY, "plan");
        Snapshot withPlan = snapshot(2, Snapshot.CommitKind.COMPACT, 20L, planProperties);
        assertCentroidCompactConflict(
                snap1, withPlan, schema, data, index, partitions, Arrays.asList(deleted, added));

        // 3. Compaction writing files with maxSequenceNumber > previous snapshot id.
        Snapshot snap2 = snapshot(2, Snapshot.CommitKind.COMPACT, 20L, null);
        ManifestEntry modifiedSeq =
                compactManifestEntry(ADD, "merged", 0L, 19L, FileSource.COMPACT, 2L);
        assertCentroidCompactConflict(
                snap1, snap2, schema, data, index, partitions, Arrays.asList(deleted, modifiedSeq));

        // 4. Compaction adding non-COMPACT FileSource files.
        ManifestEntry appendSource =
                compactManifestEntry(ADD, "merged", 0L, 19L, FileSource.APPEND, 1L);
        assertCentroidCompactConflict(
                snap1,
                snap2,
                schema,
                data,
                index,
                partitions,
                Arrays.asList(deleted, appendSource));

        // 5. Compaction deleting a range not replaced by ADD (e.g. fully deleted file).
        assertCentroidCompactConflict(
                snap1, snap2, schema, data, index, partitions, Collections.singletonList(deleted));

        // 6. Expired previous snapshot fails safe and rejects.
        SnapshotManager expiredSnapshots = mock(SnapshotManager.class);
        when(expiredSnapshots.tryGetSnapshot(1)).thenThrow(new FileNotFoundException("expired"));
        when(expiredSnapshots.snapshot(2)).thenReturn(snap2);
        CommitScanner scanner = mock(CommitScanner.class);
        when(scanner.schema(0)).thenReturn(schema);
        when(scanner.readIncrementalEntries(snap2, partitions))
                .thenReturn(Arrays.asList(deleted, added));
        ConflictDetection detection =
                createConflictDetection(scanner, true, false, false, expiredSnapshots);
        assertThat(
                        detection.checkConflicts(
                                snap2,
                                data,
                                Collections.emptyList(),
                                Collections.singletonList(index),
                                null,
                                Snapshot.CommitKind.APPEND))
                .hasValueSatisfying(
                        error -> assertThat(error).hasMessageContaining("source rows changed"));
    }

    private void assertCentroidCompactConflict(
            Snapshot previous,
            Snapshot current,
            TableSchema schema,
            List<SimpleFileEntry> data,
            IndexManifestEntry index,
            List<BinaryRow> partitions,
            List<ManifestEntry> changes)
            throws Exception {
        SnapshotManager snapshots = mock(SnapshotManager.class);
        when(snapshots.tryGetSnapshot(previous.id())).thenReturn(previous);
        when(snapshots.snapshot(current.id())).thenReturn(current);
        CommitScanner scanner = mock(CommitScanner.class);
        when(scanner.schema(0)).thenReturn(schema);
        when(scanner.readIncrementalEntries(current, partitions)).thenReturn(changes);
        ConflictDetection detection =
                createConflictDetection(scanner, true, false, false, snapshots);
        assertThat(
                        detection.checkConflicts(
                                current,
                                data,
                                Collections.emptyList(),
                                Collections.singletonList(index),
                                null,
                                Snapshot.CommitKind.APPEND))
                .hasValueSatisfying(
                        error -> assertThat(error).hasMessageContaining("source rows changed"));
    }

    private ManifestEntry compactManifestEntry(
            FileKind kind,
            String fileName,
            long from,
            long to,
            FileSource fileSource,
            long maxSequenceNumber) {
        ManifestEntry entry = manifestEntry(kind, fileName, from, new Range(from, to));
        when(entry.partition()).thenReturn(BinaryRow.EMPTY_ROW);
        when(entry.file().writeCols()).thenReturn(null);
        when(entry.file().fileSource()).thenReturn(Optional.of(fileSource));
        when(entry.file().maxSequenceNumber()).thenReturn(maxSequenceNumber);
        return entry;
    }

    private IndexManifestEntry centroidRouter(
            String name, long from, long to, long snapshot, byte[] meta, int... extraFields) {
        IndexFileMeta file =
                new IndexFileMeta(
                        "ivf-pq",
                        name,
                        100,
                        0,
                        null,
                        null,
                        new GlobalIndexMeta(
                                from,
                                to,
                                1,
                                extraFields.length == 0 ? null : extraFields,
                                meta,
                                new org.apache.paimon.index.DataEvolutionIndexSourceMeta(snapshot)
                                        .serialize()));
        return new IndexManifestEntry(ADD, BinaryRow.EMPTY_ROW, 0, file);
    }

    @Test
    void testCheckGlobalIndexRowIdExistenceBaseFileRemoved() {
        DataEvolutionConflictDetection detection = createConflictDetection();

        Optional<RuntimeException> exception =
                detection.checkConflicts(
                        snapshot(1),
                        Collections.singletonList(createFileEntryWithRowId("f1", ADD, 0L, 100L)),
                        Collections.emptyList(),
                        Collections.singletonList(
                                createGlobalIndexEntry("idx", ADD, BinaryRow.EMPTY_ROW, 0, 149)),
                        null,
                        Snapshot.CommitKind.APPEND);

        assertThat(exception).isPresent();
        assertThat(exception.get())
                .hasMessageContaining("Global index row ID existence conflict")
                .hasMessageContaining("idx")
                .hasMessageContaining("[0, 149]");
    }

    @Test
    void testCheckGlobalIndexRowIdExistenceByPartitionAndBucket() {
        DataEvolutionConflictDetection detection = createConflictDetection();
        BinaryRow partition0 = BinaryRow.singleColumn(0);
        BinaryRow partition1 = BinaryRow.singleColumn(1);

        Optional<RuntimeException> exception =
                detection.checkConflicts(
                        snapshot(1),
                        Collections.singletonList(
                                createFileEntryWithRowId("f1", ADD, partition1, 0, 0L, 150L)),
                        Collections.emptyList(),
                        Collections.singletonList(
                                createGlobalIndexEntry("idx", ADD, partition0, 0, 0, 149)),
                        null,
                        Snapshot.CommitKind.APPEND);

        assertThat(exception).isPresent();

        exception =
                detection.checkConflicts(
                        snapshot(1),
                        Collections.singletonList(
                                createFileEntryWithRowId("f1", ADD, partition0, 1, 0L, 150L)),
                        Collections.emptyList(),
                        Collections.singletonList(
                                createGlobalIndexEntry("idx", ADD, partition0, 0, 0, 149)),
                        null,
                        Snapshot.CommitKind.APPEND);

        assertThat(exception).isPresent();
    }

    @Test
    void testCheckGlobalIndexRowIdExistenceSkipsDeleteIndexEntry() {
        DataEvolutionConflictDetection detection = createConflictDetection();

        Optional<RuntimeException> exception =
                detection.checkConflicts(
                        snapshot(1),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        Collections.singletonList(
                                createGlobalIndexEntry("idx", DELETE, BinaryRow.EMPTY_ROW, 0, 149)),
                        null,
                        Snapshot.CommitKind.APPEND);

        assertThat(exception).isNotPresent();
    }

    private DataEvolutionConflictDetection createConflictDetection() {
        return (DataEvolutionConflictDetection) createConflictDetection(null, true, false);
    }

    @Test
    void testIndexOnlyCompactionSkipsDataFileConflictDetection() {
        IndexFileHandler handler = mock(IndexFileHandler.class);
        CommitScanner scanner = mock(CommitScanner.class);
        DataEvolutionConflictDetection detection = indexCompactionDetection(handler, scanner);
        Snapshot snapshot = indexSnapshot("indexes");
        IndexManifestEntry first = createGlobalIndexEntry("first", ADD, EMPTY_ROW, 0, 49);
        IndexManifestEntry second = createGlobalIndexEntry("second", ADD, EMPTY_ROW, 50, 99);
        when(handler.readManifest("indexes"))
                .thenReturn(
                        Arrays.asList(
                                first,
                                second,
                                createGlobalIndexEntry("retained", ADD, EMPTY_ROW, 100, 199)));

        assertThat(
                        detection.canSkipDataFileConflictDetection(
                                snapshot,
                                Collections.emptyList(),
                                Arrays.asList(
                                        first.toDeleteEntry(),
                                        second.toDeleteEntry(),
                                        createGlobalIndexEntry("output-1", ADD, EMPTY_ROW, 0, 99),
                                        createGlobalIndexEntry("output-2", ADD, EMPTY_ROW, 0, 99)),
                                Snapshot.CommitKind.COMPACT))
                .isTrue();
        verify(handler).readManifest("indexes");
        verifyNoInteractions(scanner);
    }

    @Test
    void testIndexOnlyCompactionRechecksInputsForEverySnapshot() {
        IndexFileHandler handler = mock(IndexFileHandler.class);
        DataEvolutionConflictDetection detection = indexCompactionDetection(handler, null);
        IndexManifestEntry input = createGlobalIndexEntry("input", ADD, EMPTY_ROW, 0, 99);
        List<IndexManifestEntry> changes =
                Arrays.asList(
                        input.toDeleteEntry(),
                        createGlobalIndexEntry("output", ADD, EMPTY_ROW, 0, 99));
        when(handler.readManifest("before")).thenReturn(Collections.singletonList(input));
        when(handler.readManifest("after-append")).thenReturn(Collections.singletonList(input));
        when(handler.readManifest("after-reassign"))
                .thenReturn(
                        Collections.singletonList(
                                createGlobalIndexEntry("input", ADD, EMPTY_ROW, 1000, 1099)));
        when(handler.readManifest("after-replacement"))
                .thenReturn(
                        Collections.singletonList(
                                createGlobalIndexEntry("other", ADD, EMPTY_ROW, 0, 99)));

        for (String manifest : Arrays.asList("before", "after-append")) {
            assertThat(
                            detection.canSkipDataFileConflictDetection(
                                    indexSnapshot(manifest),
                                    Collections.emptyList(),
                                    changes,
                                    Snapshot.CommitKind.COMPACT))
                    .isTrue();
        }
        for (String manifest : Arrays.asList("after-reassign", "after-replacement")) {
            assertThat(
                            detection.canSkipDataFileConflictDetection(
                                    indexSnapshot(manifest),
                                    Collections.emptyList(),
                                    changes,
                                    Snapshot.CommitKind.COMPACT))
                    .isFalse();
        }
    }

    @Test
    void testIndexOnlyCompactionRequiresMatchingInputMetadata() {
        IndexFileHandler handler = mock(IndexFileHandler.class);
        DataEvolutionConflictDetection detection = indexCompactionDetection(handler, null);
        IndexManifestEntry input = createGlobalIndexEntry("input", ADD, EMPTY_ROW, 0, 99);
        List<IndexManifestEntry> changes =
                Arrays.asList(
                        input.toDeleteEntry(),
                        createGlobalIndexEntry("output", ADD, EMPTY_ROW, 0, 99));
        List<IndexManifestEntry> changedInputs =
                Arrays.asList(
                        new IndexManifestEntry(
                                ADD, BinaryRow.singleColumn(1), 0, input.indexFile()),
                        new IndexManifestEntry(ADD, EMPTY_ROW, 1, input.indexFile()),
                        input.toDeleteEntry(),
                        indexEntryWithMeta(
                                "input", "btree", new GlobalIndexMeta(0, 99, 1, null, null)),
                        indexEntryWithMeta(
                                "input",
                                "btree",
                                new GlobalIndexMeta(0, 99, 0, new int[] {1}, null)),
                        indexEntryWithMeta(
                                "input",
                                "btree",
                                new GlobalIndexMeta(0, 99, 0, null, new byte[] {1})),
                        indexEntryWithMeta(
                                "input",
                                "btree",
                                new GlobalIndexMeta(0, 99, 0, null, null, new byte[] {1})),
                        indexEntryWithMeta(
                                "input", "bitmap", new GlobalIndexMeta(0, 99, 0, null, null)));
        for (IndexManifestEntry changedInput : changedInputs) {
            when(handler.readManifest("indexes"))
                    .thenReturn(Collections.singletonList(changedInput));
            assertThat(
                            detection.canSkipDataFileConflictDetection(
                                    indexSnapshot("indexes"),
                                    Collections.emptyList(),
                                    changes,
                                    Snapshot.CommitKind.COMPACT))
                    .as("changed input: %s", changedInput)
                    .isFalse();
        }
    }

    @Test
    void testIndexOnlyCompactionRequiresMatchingOutputScope() {
        IndexFileHandler handler = mock(IndexFileHandler.class);
        DataEvolutionConflictDetection detection = indexCompactionDetection(handler, null);
        IndexManifestEntry input = createGlobalIndexEntry("input", ADD, EMPTY_ROW, 0, 99);
        IndexManifestEntry output = createGlobalIndexEntry("output", ADD, EMPTY_ROW, 0, 99);
        List<IndexManifestEntry> changedOutputs =
                Arrays.asList(
                        new IndexManifestEntry(
                                ADD, BinaryRow.singleColumn(1), 0, output.indexFile()),
                        new IndexManifestEntry(ADD, EMPTY_ROW, 1, output.indexFile()),
                        indexEntryWithMeta(
                                "output", "bitmap", new GlobalIndexMeta(0, 99, 0, null, null)),
                        indexEntryWithMeta(
                                "output", "btree", new GlobalIndexMeta(0, 99, 1, null, null)),
                        indexEntryWithMeta(
                                "output",
                                "btree",
                                new GlobalIndexMeta(0, 99, 0, new int[] {1}, null)));
        for (IndexManifestEntry changedOutput : changedOutputs) {
            assertThat(
                            detection.canSkipDataFileConflictDetection(
                                    indexSnapshot("indexes"),
                                    Collections.emptyList(),
                                    Arrays.asList(input.toDeleteEntry(), changedOutput),
                                    Snapshot.CommitKind.COMPACT))
                    .isFalse();
        }
        verifyNoInteractions(handler);
    }

    @Test
    void testIndexOnlyCompactionDoesNotFillGapsOrChangeCoverage() {
        IndexFileHandler handler = mock(IndexFileHandler.class);
        DataEvolutionConflictDetection detection = indexCompactionDetection(handler, null);
        IndexManifestEntry first = createGlobalIndexEntry("first", DELETE, EMPTY_ROW, 0, 49);
        IndexManifestEntry second = createGlobalIndexEntry("second", DELETE, EMPTY_ROW, 60, 99);
        for (Range output : Arrays.asList(new Range(0, 99), new Range(0, 49), new Range(0, 109))) {
            assertThat(
                            detection.canSkipDataFileConflictDetection(
                                    indexSnapshot("indexes"),
                                    Collections.emptyList(),
                                    Arrays.asList(
                                            first,
                                            second,
                                            createGlobalIndexEntry(
                                                    "output",
                                                    ADD,
                                                    EMPTY_ROW,
                                                    output.from,
                                                    output.to)),
                                    Snapshot.CommitKind.COMPACT))
                    .isFalse();
        }
        verifyNoInteractions(handler);
    }

    @Test
    void testIndexOnlyCompactionFallsBackForOtherIndexChanges() {
        IndexFileHandler handler = mock(IndexFileHandler.class);
        DataEvolutionConflictDetection detection = indexCompactionDetection(handler, null);
        IndexManifestEntry input = createGlobalIndexEntry("input", DELETE, EMPTY_ROW, 0, 99);
        IndexManifestEntry output = createGlobalIndexEntry("output", ADD, EMPTY_ROW, 0, 99);
        List<List<IndexManifestEntry>> changes =
                Arrays.asList(
                        Collections.emptyList(),
                        Collections.singletonList(input),
                        Collections.singletonList(output),
                        Arrays.asList(input, input, output),
                        Arrays.asList(input, output, output),
                        Arrays.asList(
                                input, createGlobalIndexEntry("input", ADD, EMPTY_ROW, 0, 99)),
                        Arrays.asList(
                                input,
                                output,
                                createDvIndexEntry("dv", ADD, Collections.singletonList("data"))));
        for (List<IndexManifestEntry> change : changes) {
            assertThat(
                            detection.canSkipDataFileConflictDetection(
                                    indexSnapshot("indexes"),
                                    Collections.emptyList(),
                                    change,
                                    Snapshot.CommitKind.COMPACT))
                    .isFalse();
        }
        verifyNoInteractions(handler);
    }

    @Test
    void testIndexOnlyCompactionDoesNotBypassDataOrHistoricalChecks() {
        IndexFileHandler handler = mock(IndexFileHandler.class);
        DataEvolutionConflictDetection detection = indexCompactionDetection(handler, null);
        List<IndexManifestEntry> changes =
                Arrays.asList(
                        createGlobalIndexEntry("input", DELETE, EMPTY_ROW, 0, 99),
                        createGlobalIndexEntry("output", ADD, EMPTY_ROW, 0, 99));
        for (Snapshot.CommitKind kind :
                Arrays.asList(Snapshot.CommitKind.APPEND, Snapshot.CommitKind.OVERWRITE)) {
            assertThat(
                            detection.canSkipDataFileConflictDetection(
                                    indexSnapshot("indexes"),
                                    Collections.emptyList(),
                                    changes,
                                    kind))
                    .isFalse();
        }
        assertThat(
                        detection.canSkipDataFileConflictDetection(
                                indexSnapshot("indexes"),
                                Collections.singletonList(
                                        manifestEntry(ADD, "data", 0L, new Range(0, 99))),
                                changes,
                                Snapshot.CommitKind.COMPACT))
                .isFalse();
        assertThat(
                        detection.canSkipDataFileConflictDetection(
                                snapshot(1),
                                Collections.emptyList(),
                                changes,
                                Snapshot.CommitKind.COMPACT))
                .isFalse();
        detection.setRowIdCheckFromSnapshot(1L);
        assertThat(
                        detection.canSkipDataFileConflictDetection(
                                indexSnapshot("indexes"),
                                Collections.emptyList(),
                                changes,
                                Snapshot.CommitKind.COMPACT))
                .isFalse();
        verifyNoInteractions(handler);
    }

    private DataEvolutionConflictDetection indexCompactionDetection(
            IndexFileHandler handler, @Nullable CommitScanner scanner) {
        return new DataEvolutionConflictDetection(
                "test-table",
                "test-user",
                RowType.of(),
                null,
                BucketMode.BUCKET_UNAWARE,
                false,
                false,
                handler,
                null,
                scanner);
    }

    private Snapshot indexSnapshot(String manifest) {
        Snapshot snapshot = mock(Snapshot.class);
        when(snapshot.indexManifest()).thenReturn(manifest);
        return snapshot;
    }

    private IndexManifestEntry indexEntryWithMeta(
            String fileName, String indexType, GlobalIndexMeta meta) {
        return new IndexManifestEntry(
                ADD, EMPTY_ROW, 0, new IndexFileMeta(indexType, fileName, 11, 1, meta, null));
    }

    private ConflictDetection createConflictDetection(
            @Nullable CommitScanner scanner,
            boolean dataEvolutionEnabled,
            boolean primaryKeyTable) {
        return createConflictDetection(scanner, dataEvolutionEnabled, primaryKeyTable, false, null);
    }

    private ConflictDetection createConflictDetection(
            @Nullable CommitScanner scanner,
            boolean dataEvolutionEnabled,
            boolean primaryKeyTable,
            boolean pkClusteringOverride,
            @Nullable SnapshotManager snapshotManager) {
        return ConflictDetection.create(
                "test-table",
                "test-user",
                RowType.of(),
                null,
                primaryKeyTable ? (left, right) -> 0 : null,
                BucketMode.HASH_FIXED,
                false,
                dataEvolutionEnabled,
                false,
                pkClusteringOverride,
                null,
                snapshotManager,
                scanner);
    }

    private CommitFailRetryResult commitFailRetryResult(
            @Nullable Snapshot latestSnapshot, @Nullable List<SimpleFileEntry> baseDataFiles) {
        return (CommitFailRetryResult)
                RetryCommitResult.forCommitFail(
                        latestSnapshot,
                        baseDataFiles,
                        new RuntimeException("expected test retry"),
                        null);
    }

    private ManifestEntry manifestEntry(
            FileKind kind, String fileName, @Nullable Long firstRowId, @Nullable Range rowIdRange) {
        ManifestEntry entry = mock(ManifestEntry.class);
        DataFileMeta file = mock(DataFileMeta.class);
        when(entry.kind()).thenReturn(kind);
        when(entry.file()).thenReturn(file);
        when(file.fileName()).thenReturn(fileName);
        when(file.firstRowId()).thenReturn(firstRowId);
        if (rowIdRange != null) {
            when(file.nonNullRowIdRange()).thenReturn(rowIdRange);
        }
        return entry;
    }

    private Snapshot snapshot(long id) {
        return snapshot(id, Snapshot.CommitKind.APPEND, null, null);
    }

    private Snapshot snapshot(
            long id,
            Snapshot.CommitKind commitKind,
            @Nullable Long nextRowId,
            @Nullable Map<String, String> properties) {
        return new Snapshot(
                id,
                0,
                null,
                null,
                null,
                null,
                null,
                null,
                null,
                "commit-user",
                null,
                id,
                commitKind,
                id,
                0,
                0,
                null,
                null,
                null,
                properties,
                nextRowId,
                null,
                null);
    }

    /** Captures the events {@link ConflictDetection} logs at or above the given level. */
    private static class CapturedLogs extends AbstractAppender implements AutoCloseable {

        private final Logger logger = (Logger) LogManager.getLogger(ConflictDetection.class);
        private final Level previousLevel = logger.getLevel();
        private final List<LogEvent> events = new ArrayList<>();

        private CapturedLogs(Level level) {
            super(
                    "conflict-detection-logs",
                    null,
                    PatternLayout.createDefaultLayout(),
                    false,
                    Property.EMPTY_ARRAY);
            start();
            logger.addAppender(this);
            logger.setLevel(level);
        }

        @Override
        public void append(LogEvent event) {
            events.add(event.toImmutable());
        }

        private List<LogEvent> events(Level level) {
            return events.stream().filter(e -> e.getLevel() == level).collect(Collectors.toList());
        }

        @Override
        public void close() {
            logger.removeAppender(this);
            logger.setLevel(previousLevel);
            stop();
        }
    }
}
