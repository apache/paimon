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

package org.apache.paimon.append.dataevolution;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.catalog.RenamingSnapshotCommit;
import org.apache.paimon.catalog.SnapshotCommit;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.Blob;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.VideoFrameDescriptor;
import org.apache.paimon.data.serializer.InternalRowSerializer;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.globalindex.GlobalIndexBuilderUtils;
import org.apache.paimon.globalindex.ScanResult;
import org.apache.paimon.globalindex.btree.BTreeIndexOptions;
import org.apache.paimon.globalindex.sorted.SortedGlobalIndexScanner;
import org.apache.paimon.globalindex.sorted.SortedGlobalIndexTestUtils;
import org.apache.paimon.index.DataEvolutionIndexSourceMeta;
import org.apache.paimon.index.GlobalIndexMeta;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.io.CompactIncrement;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataFilePathFactory;
import org.apache.paimon.io.DataIncrement;
import org.apache.paimon.manifest.FileEntry;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.manifest.FileSource;
import org.apache.paimon.manifest.IndexManifestEntry;
import org.apache.paimon.manifest.IndexManifestFile;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.manifest.ManifestFile;
import org.apache.paimon.manifest.ManifestFileMeta;
import org.apache.paimon.manifest.ManifestList;
import org.apache.paimon.operation.FileStoreCommitImpl;
import org.apache.paimon.operation.LocalOrphanFilesClean;
import org.apache.paimon.operation.Lock;
import org.apache.paimon.options.ExpireConfig;
import org.apache.paimon.options.MemorySize;
import org.apache.paimon.partition.PartitionPredicate;
import org.apache.paimon.partition.PartitionStatistics;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.stats.SimpleStats;
import org.apache.paimon.stats.Statistics;
import org.apache.paimon.table.CatalogEnvironment;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.TableTestBase;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.IOUtils;
import org.apache.paimon.utils.Pair;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.SegmentsCache;
import org.apache.paimon.utils.SnapshotManager;
import org.apache.paimon.utils.TagManager;
import org.apache.paimon.utils.ThrowingConsumer;
import org.apache.paimon.utils.UriReader;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import javax.annotation.Nullable;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.zip.CRC32;

import static org.apache.paimon.append.dataevolution.SerializationAssignment.PLAN_FILE_PROPERTY;
import static org.apache.paimon.append.dataevolution.SerializationAssignment.REASSIGN_SNAPSHOT_ID;
import static org.apache.paimon.append.dataevolution.SerializationAssignment.planFile;
import static org.apache.paimon.append.dataevolution.SerializationAssignment.readPlan;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link DataEvolutionRowIdReassigner}. */
public class DataEvolutionRowIdReassignerTest extends TableTestBase {

    private static final byte[] VIDEO_PAYLOAD = new byte[] {11, 22, 33, 44};

    private static final int LARGE_ENTRY_COUNT = 10_000;
    private static final int LARGE_MANIFEST_FILE_COUNT = 20;
    private static final long LARGE_ENTRY_ROW_COUNT = 2L;
    private static final long RANDOM_PARTITION_SEED = 20260519L;
    private static final String LARGE_FILE_PREFIX = "large-partition-";
    private static final String LARGE_FILE_SUFFIX = ".parquet";
    private static final int LARGE_PARTITION_ID_WIDTH = 7;
    private static final String[] DATA_INTEGRITY_PARTITIONS = {"a", "b", "c", "d"};
    private static final int DATA_INTEGRITY_FILES_PER_PARTITION = 6;
    private static final long SCRAMBLED_ROW_ID_GAP = 100_000_000L;
    private static final long SCRAMBLED_ROW_ID_SEED = 20260710L;

    @Override
    protected Schema schemaDefault() {
        Schema.Builder schemaBuilder = Schema.newBuilder();
        schemaBuilder.column("pt", DataTypes.STRING());
        schemaBuilder.column("id", DataTypes.INT());
        schemaBuilder.column("payload", DataTypes.STRING());
        schemaBuilder.partitionKeys("pt");
        schemaBuilder.option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true");
        schemaBuilder.option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true");
        schemaBuilder.option(CoreOptions.GLOBAL_INDEX_ENABLED.key(), "true");
        schemaBuilder.option(BTreeIndexOptions.BTREE_INDEX_RECORDS_PER_RANGE.key(), "1");
        return schemaBuilder.build();
    }

    private Schema unpartitionedSchema() {
        Schema.Builder schemaBuilder = Schema.newBuilder();
        schemaBuilder.column("id", DataTypes.INT());
        schemaBuilder.column("payload", DataTypes.STRING());
        schemaBuilder.option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true");
        schemaBuilder.option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true");
        return schemaBuilder.build();
    }

    @Test
    public void testProjectedPlannerBuildsExpectedPlan() throws Exception {
        catalog.createTable(identifier(), projectedPlannerSchema(), true);
        FileStoreTable table = getTableDefault();
        writeOneRow(table, "a", 0);
        writeOneRow(table, "b", 1);
        writeOneRow(table, "a", 2);

        DataEvolutionRowIdAssignmentPlanner.Result result = planProjectedState(table, null);

        assertThat(result.isEmpty()).isFalse();
        assertThat(result.totalOffset).isEqualTo(2L);
        assertThat(result.manifestOrdinals).isNotEmpty().isSorted();
        assertThat(result.rowIdMappings).hasSize(1);
        Map.Entry<BinaryRow, RowRangeMappingIndex> mapping =
                result.rowIdMappings.entrySet().iterator().next();
        assertThat(mapping.getKey().getString(0).toString()).isEqualTo("a");
        assertThat(mapping.getValue().map(new Range(0L, 0L))).hasValue(new Range(0L, 0L));
        assertThat(mapping.getValue().map(new Range(1L, 1L))).isEmpty();
        assertThat(mapping.getValue().map(new Range(2L, 2L))).hasValue(new Range(1L, 1L));
    }

    @Test
    public void testProjectedPlannerAppliesPartitionPredicate() throws Exception {
        catalog.createTable(identifier(), projectedPlannerSchema(), true);
        FileStoreTable table = getTableDefault();
        writeOneRow(table, "a", 0);
        writeOneRow(table, "b", 1);
        writeOneRow(table, "a", 2);
        PartitionPredicate onlyB =
                PartitionPredicate.fromMaps(
                        table.schema().logicalPartitionType(),
                        Collections.singletonList(Collections.singletonMap("pt", "b")),
                        table.coreOptions().partitionDefaultName());

        DataEvolutionRowIdAssignmentPlanner.Result result = planProjectedState(table, onlyB);

        assertThat(result.isEmpty()).isTrue();
        assertThat(result.manifestOrdinals).isEmpty();
        assertThat(result.totalOffset).isZero();
    }

    @Test
    public void testInitialCapacityEstimatesLiveFileRangesAfterDeletes() {
        assertThat(
                        DataEvolutionRowIdAssignmentPlanner.initialLiveFileRangeCapacity(
                                13_572_157L, 0L))
                .isEqualTo(13_572_157);
        assertThat(
                        DataEvolutionRowIdAssignmentPlanner.initialLiveFileRangeCapacity(
                                800_000_000L, 799_999_990L))
                .isEqualTo(10);
        assertThat(
                        DataEvolutionRowIdAssignmentPlanner.initialLiveFileRangeCapacity(
                                800_000_000L, 0L))
                .isEqualTo(1 << 24);
    }

    private DataEvolutionRowIdAssignmentPlanner.Result planProjectedState(
            FileStoreTable table, PartitionPredicate predicate) {
        Snapshot snapshot = table.snapshotManager().latestSnapshot();
        ManifestList manifestList = table.store().manifestListFactory().create();
        List<ManifestFileMeta> manifestMetas = manifestList.readDataManifests(snapshot);
        DataEvolutionRowIdAssignmentPlanner state =
                new DataEvolutionRowIdAssignmentPlanner(table, predicate, manifestMetas);
        List<List<ManifestFileMeta>> groups = Collections.singletonList(manifestMetas);
        return state.plan(groups);
    }

    private Schema projectedPlannerSchema() {
        Schema.Builder schemaBuilder = Schema.newBuilder();
        schemaBuilder.column("pt", DataTypes.STRING());
        schemaBuilder.column("id", DataTypes.INT());
        schemaBuilder.column("payload", DataTypes.STRING());
        schemaBuilder.partitionKeys("pt");
        schemaBuilder.option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true");
        schemaBuilder.option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true");
        return schemaBuilder.build();
    }

    @Test
    public void testReassignRowIdsByPartition() throws Exception {
        FileStoreTable table = createTableWithInterleavedPartitions();

        assertThat(table.snapshotManager().latestSnapshot().nextRowId()).isEqualTo(5L);

        DataEvolutionRowIdReassigner.Result result =
                new DataEvolutionRowIdReassigner(table).reassign("test-reassign-row-id");

        assertThat(result.reassigned).isTrue();
        assertThat(result.previousSnapshotId).isEqualTo(5L);
        assertThat(result.newSnapshotId).isEqualTo(6L);
        assertThat(result.firstAssignedRowId).isEqualTo(5L);
        assertThat(result.nextRowId).isEqualTo(10L);
        assertThat(result.fileCount).isEqualTo(5L);
        assertThat(result.rowCount).isEqualTo(5L);
        assertThat(result.indexFileCount).isEqualTo(0L);

        Map<String, List<Long>> rowIdsByPartition = rowIdsByPartition(table);
        assertThat(rowIdsByPartition).hasSize(2);
        assertThat(rowIdsByPartition).containsEntry("pt=a/", Arrays.asList(5L, 6L, 7L));
        assertThat(rowIdsByPartition).containsEntry("pt=b/", Arrays.asList(8L, 9L));
        assertThat(table.snapshotManager().latestSnapshot().nextRowId()).isEqualTo(10L);
        assertPersistedPlan(table);
    }

    @Test
    public void testInheritedPropertiesDoNotMarkReassignment() throws Exception {
        FileStoreTable table = createTableWithInterleavedPartitions();
        new DataEvolutionRowIdReassigner(table).reassign();
        Snapshot reassigned = table.snapshotManager().latestSnapshot();
        assertThat(planFile(reassigned)).isNotNull();

        compactManifests(table);
        Snapshot compacted = table.snapshotManager().latestSnapshot();
        assertThat(compacted.id()).isGreaterThan(reassigned.id());
        assertThat(compacted.properties()).isEqualTo(reassigned.properties());
        assertThat(planFile(compacted)).isNull();

        try (FileStoreCommitImpl commit =
                (FileStoreCommitImpl) table.store().newCommit("test-rollback-plan", table)) {
            assertThat(commit.rollbackToAsLatest(reassigned)).isTrue();
        }
        Snapshot rolledBack = table.snapshotManager().latestSnapshot();
        assertThat(rolledBack.properties()).isEqualTo(reassigned.properties());
        assertThat(planFile(rolledBack)).isNull();
        assertThat(planFile(reassigned)).isNotNull();
        assertThat(
                        readPlan(table.fileIO(), table.store().pathFactory(), planFile(reassigned))
                                .snapshotId())
                .isEqualTo(reassigned.id());

        // The rollback created a permanent protection tag pinning the reassigned snapshot, which
        // would retain its reassign-plan file through expiration. Remove it to exercise the
        // unprotected plan-cleanup path this test is about.
        List<String> protectionTags =
                table.tagManager()
                        .tagNames(
                                name ->
                                        name.startsWith(
                                                TagManager.ROLLBACK_TO_AS_LATEST_TAG_PREFIX));
        assertThat(protectionTags).hasSize(1);
        table.tagManager().deleteAllTagsOfOneSnapshot(protectionTags);

        Path plan = table.store().pathFactory().toManifestFilePath(planFile(reassigned));
        table.newExpireSnapshots()
                .config(ExpireConfig.builder().snapshotRetainMin(1).snapshotRetainMax(1).build())
                .expire();
        assertThat(table.snapshotManager().snapshotExists(reassigned.id())).isFalse();
        assertThat(table.fileIO().exists(plan)).isFalse();
        assertThat(planFile(table.snapshotManager().latestSnapshot())).isNull();
    }

    @Test
    public void testReassignPlanCleanup() throws Exception {
        FileStoreTable table = createTableWithInterleavedPartitions();
        new DataEvolutionRowIdReassigner(table).reassign();
        Snapshot reassigned = table.snapshotManager().latestSnapshot();
        Path plan = table.store().pathFactory().toManifestFilePath(planFile(reassigned));
        Path orphan =
                table.store()
                        .pathFactory()
                        .toManifestFilePath(
                                "snapshot-99999-00000000-0000-0000-0000-000000000000.reassign-plan");
        table.fileIO().newOutputStream(orphan, false).close();

        new LocalOrphanFilesClean(table, System.currentTimeMillis() + 2000).clean();
        assertThat(table.fileIO().exists(plan)).isTrue();
        assertThat(table.fileIO().exists(orphan)).isFalse();

        table.createTag("reassign", reassigned.id());
        writeOneRow(table, "c", 100);
        assertThat(planFile(table.snapshotManager().latestSnapshot())).isNull();
        table.newExpireSnapshots()
                .config(ExpireConfig.builder().snapshotRetainMin(1).snapshotRetainMax(1).build())
                .expire();
        assertThat(table.snapshotManager().snapshotExists(reassigned.id())).isFalse();
        assertThat(table.fileIO().exists(plan)).isTrue();
        new LocalOrphanFilesClean(table, System.currentTimeMillis() + 2000).clean();
        assertThat(table.fileIO().exists(plan)).isTrue();

        table.deleteTag("reassign");
        assertThat(table.tagManager().tagExists("reassign")).isFalse();
        assertThat(table.fileIO().exists(plan)).isTrue();
        new LocalOrphanFilesClean(table, System.currentTimeMillis() + 2000).clean();
        assertThat(table.fileIO().exists(plan)).isFalse();
    }

    @Test
    public void testReassignPlanExpiresWithSnapshot() throws Exception {
        FileStoreTable table = createTableWithInterleavedPartitions();
        new DataEvolutionRowIdReassigner(table).reassign();
        Path plan =
                table.store()
                        .pathFactory()
                        .toManifestFilePath(planFile(table.snapshotManager().latestSnapshot()));
        writeOneRow(table, "c", 100);
        table.newExpireSnapshots()
                .config(ExpireConfig.builder().snapshotRetainMin(1).snapshotRetainMax(1).build())
                .expire();
        assertThat(table.fileIO().exists(plan)).isFalse();
    }

    @Test
    public void testReassignPlansAreIndependentAcrossBranches() throws Exception {
        FileStoreTable table = createTableWithInterleavedPartitions();
        table.createTag("base", table.snapshotManager().latestSnapshot().id());
        table.createBranch("other", "base");
        FileStoreTable branch = table.switchToBranch("other");
        assertThat(branch.store().pathFactory().manifestPath())
                .isEqualTo(table.store().pathFactory().manifestPath());

        new DataEvolutionRowIdReassigner(table).reassign("main-reassign");
        new DataEvolutionRowIdReassigner(branch).reassign("branch-reassign");
        Snapshot mainSnapshot = table.snapshotManager().latestSnapshot();
        Snapshot branchSnapshot = branch.snapshotManager().latestSnapshot();
        assertThat(mainSnapshot.id()).isEqualTo(branchSnapshot.id());
        assertThat(planFile(mainSnapshot)).isNotEqualTo(planFile(branchSnapshot));
        assertPersistedPlan(table);
        assertPersistedPlan(branch);
    }

    @Test
    public void testReassignAfterRollbackUsesNewPlanFile() throws Exception {
        FileStoreTable table = createTableWithInterleavedPartitions();
        long base = table.snapshotManager().latestSnapshot().id();
        new DataEvolutionRowIdReassigner(table).reassign("before-rollback");
        String oldPlan = planFile(table.snapshotManager().latestSnapshot());
        table.rollbackTo(base);
        assertThat(table.snapshotManager().latestSnapshot().id()).isEqualTo(base);
        assertThat(table.fileIO().exists(table.store().pathFactory().toManifestFilePath(oldPlan)))
                .isTrue();

        new DataEvolutionRowIdReassigner(table).reassign("after-rollback");
        Snapshot latest = table.snapshotManager().latestSnapshot();
        assertThat(latest.id()).isEqualTo(base + 1);
        assertThat(planFile(latest)).isNotEqualTo(oldPlan);
        assertPersistedPlan(table);
    }

    @Test
    public void testLosingReassignDoesNotDeleteCommittedPlan() throws Exception {
        FileStoreTable original = createTableWithInterleavedPartitions();
        long targetId = original.snapshotManager().latestSnapshot().id() + 1;
        String planPrefix = "snapshot-" + targetId + "-";
        CountDownLatch checkedAbsent = new CountDownLatch(2);
        Set<String> planNames = Collections.synchronizedSet(new HashSet<>());
        LocalFileIO racingIO =
                new LocalFileIO() {
                    @Override
                    public boolean exists(Path path) throws IOException {
                        boolean result = super.exists(path);
                        if (!result
                                && path.getName().startsWith(planPrefix)
                                && path.getName().endsWith(".reassign-plan")) {
                            // Both creates observe an absent path before either opens its stream.
                            planNames.add(path.getName());
                            checkedAbsent.countDown();
                            awaitReassignLatch(checkedAbsent);
                        }
                        return result;
                    }
                };
        FileStoreTable table =
                FileStoreTableFactory.create(racingIO, original.location(), original.schema());
        CountDownLatch plansWritten = new CountDownLatch(2);
        CountDownLatch releaseLoser = new CountDownLatch(1);
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try {
            Future<DataEvolutionRowIdReassigner.Result> winner =
                    executor.submit(
                            () ->
                                    new DataEvolutionRowIdReassigner(
                                                    table,
                                                    null,
                                                    () -> {
                                                        plansWritten.countDown();
                                                        awaitReassignLatch(plansWritten);
                                                    })
                                            .reassign("winner"));
            Future<DataEvolutionRowIdReassigner.Result> loser =
                    executor.submit(
                            () ->
                                    new DataEvolutionRowIdReassigner(
                                                    table,
                                                    null,
                                                    () -> {
                                                        plansWritten.countDown();
                                                        awaitReassignLatch(releaseLoser);
                                                    })
                                            .reassign("loser"));
            assertThat(winner.get(30, TimeUnit.SECONDS).reassigned).isTrue();
            Snapshot committed = table.snapshotManager().latestSnapshot();
            assertThat(committed.commitUser()).isEqualTo("winner");
            releaseLoser.countDown();
            assertThatThrownBy(() -> loser.get(30, TimeUnit.SECONDS))
                    .isInstanceOf(ExecutionException.class)
                    .hasStackTraceContaining("OVERWRITE snapshot");
            assertThat(planNames).hasSize(2);
            for (String planName : planNames) {
                assertThat(
                                table.fileIO()
                                        .exists(
                                                table.store()
                                                        .pathFactory()
                                                        .toManifestFilePath(planName)))
                        .isTrue();
            }
            new LocalOrphanFilesClean(table, System.currentTimeMillis() + 2000).clean();
            for (String planName : planNames) {
                assertThat(
                                table.fileIO()
                                        .exists(
                                                table.store()
                                                        .pathFactory()
                                                        .toManifestFilePath(planName)))
                        .isEqualTo(planName.equals(planFile(committed)));
            }
            assertPersistedPlan(table);
        } finally {
            releaseLoser.countDown();
            executor.shutdownNow();
        }
    }

    @Test
    public void testCommittedPlanSurvivesFalseCommitResult() throws Exception {
        FileStoreTable original = createTableWithInterleavedPartitions();
        AtomicBoolean committedButReturnedFalse = new AtomicBoolean();
        CatalogEnvironment environment =
                new CatalogEnvironment(null, null, null, null, null, null, false, false) {
                    @Override
                    public SnapshotCommit snapshotCommit(
                            SnapshotManager manager, CoreOptions options, String commitUser) {
                        SnapshotCommit delegate = new RenamingSnapshotCommit(manager, Lock.empty());
                        return new SnapshotCommit(Lock.empty()) {
                            @Override
                            protected boolean commitImpl(
                                    @Nullable String baseUuid,
                                    Snapshot snapshot,
                                    String branch,
                                    List<PartitionStatistics> statistics)
                                    throws Exception {
                                boolean committed =
                                        delegate.commit(baseUuid, snapshot, branch, statistics);
                                if (committed) {
                                    committedButReturnedFalse.set(true);
                                    return false;
                                }
                                return committed;
                            }

                            @Override
                            protected void closeImpl() throws Exception {
                                delegate.close();
                            }
                        };
                    }
                };
        FileStoreTable table =
                FileStoreTableFactory.create(
                        original.fileIO(), original.location(), original.schema(), environment);
        // Reuse the false-success failure model covered by FileStoreCommitTest.
        assertThatThrownBy(() -> new DataEvolutionRowIdReassigner(table).reassign("false-result"))
                .hasMessageContaining("OVERWRITE snapshot");
        assertThat(committedButReturnedFalse).isTrue();
        Snapshot committed = table.snapshotManager().latestSnapshot();
        assertThat(committed.commitUser()).isEqualTo("false-result");
        new LocalOrphanFilesClean(table, System.currentTimeMillis() + 2000).clean();
        assertPersistedPlan(table);
    }

    private static void awaitReassignLatch(CountDownLatch latch) {
        try {
            assertThat(latch.await(20, TimeUnit.SECONDS))
                    .as("Concurrent reassignment barrier")
                    .isTrue();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(e);
        }
    }

    @Test
    public void testValidatePlanChecksumBeforeDeserialization() throws Exception {
        FileStoreTable table = createTableWithInterleavedPartitions();
        new DataEvolutionRowIdReassigner(table).reassign();
        Snapshot snapshot = table.snapshotManager().latestSnapshot();
        Path path = table.store().pathFactory().toManifestFilePath(planFile(snapshot));
        byte[] bytes = IOUtils.readFully(table.fileIO().newInputStream(path), true);
        // Version and the three long fields precede the partition count.
        int partitionCountOffset = Integer.BYTES + 3 * Long.BYTES;
        int partitionSizeOffset = partitionCountOffset + Integer.BYTES;
        int partitionSize = ByteBuffer.wrap(bytes).getInt(partitionSizeOffset);
        int arityOffset = partitionSizeOffset + Integer.BYTES;
        int mappingCountOffset = arityOffset + partitionSize;
        int[] offsets = {
            partitionCountOffset, partitionSizeOffset, arityOffset, mappingCountOffset
        };
        for (int offset : offsets) {
            for (int length : new int[] {-1, Integer.MAX_VALUE}) {
                byte[] corrupted = bytes.clone();
                ByteBuffer.wrap(corrupted).putInt(offset, length);
                overwritePlan(table, path, corrupted);
                assertThatThrownBy(
                                () ->
                                        readPlan(
                                                table.fileIO(),
                                                table.store().pathFactory(),
                                                planFile(snapshot)))
                        .as("Invalid length %s at offset %s", length, offset)
                        .isInstanceOf(IOException.class)
                        .hasMessageContaining("checksum");
            }
        }
    }

    @Test
    public void testRejectInvalidReassignPlan() throws Exception {
        FileStoreTable table = createTableWithInterleavedPartitions();
        new DataEvolutionRowIdReassigner(table).reassign();
        Snapshot snapshot = table.snapshotManager().latestSnapshot();
        Path path = table.store().pathFactory().toManifestFilePath(planFile(snapshot));
        byte[] bytes = IOUtils.readFully(table.fileIO().newInputStream(path), true);
        byte[] corrupted = bytes.clone();
        corrupted[corrupted.length - 1] ^= 1;
        overwritePlan(table, path, corrupted);
        assertThatThrownBy(
                        () ->
                                readPlan(
                                        table.fileIO(),
                                        table.store().pathFactory(),
                                        planFile(snapshot)))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("checksum");

        corrupted = bytes.clone();
        corrupted[3] = 99;
        CRC32 checksum = new CRC32();
        checksum.update(corrupted, 0, corrupted.length - Long.BYTES);
        ByteBuffer.wrap(corrupted).putLong(corrupted.length - Long.BYTES, checksum.getValue());
        overwritePlan(table, path, corrupted);
        assertThatThrownBy(
                        () ->
                                readPlan(
                                        table.fileIO(),
                                        table.store().pathFactory(),
                                        planFile(snapshot)))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("version: 99");

        for (int length : new int[] {0, Long.BYTES - 1, bytes.length - 1}) {
            overwritePlan(table, path, Arrays.copyOf(bytes, length));
            assertThatThrownBy(
                            () ->
                                    readPlan(
                                            table.fileIO(),
                                            table.store().pathFactory(),
                                            planFile(snapshot)))
                    .isInstanceOf(IOException.class);
        }
    }

    private long planFileCount(FileStoreTable table) throws IOException {
        return Arrays.stream(table.fileIO().listStatus(table.store().pathFactory().manifestPath()))
                .filter(
                        file ->
                                file.getPath().getName().startsWith("snapshot-")
                                        && file.getPath().getName().endsWith(".reassign-plan"))
                .count();
    }

    private void overwritePlan(FileStoreTable table, Path path, byte[] bytes) throws IOException {
        try (OutputStream out = table.fileIO().newOutputStream(path, true)) {
            out.write(bytes);
        }
    }

    private void assertPersistedPlan(FileStoreTable table) throws Exception {
        Snapshot snapshot = Snapshot.fromJson(table.snapshotManager().latestSnapshot().toJson());
        assertThat(snapshot.properties())
                .containsEntry(REASSIGN_SNAPSHOT_ID, Long.toString(snapshot.id()))
                .containsKey(PLAN_FILE_PROPERTY);
        String prefix = "snapshot-" + snapshot.id() + "-";
        String fileName = planFile(snapshot);
        assertThat(fileName).startsWith(prefix).endsWith(".reassign-plan");
        UUID.fromString(
                fileName.substring(prefix.length(), fileName.length() - ".reassign-plan".length()));
        SerializationAssignment assignment =
                readPlan(table.fileIO(), table.store().pathFactory(), planFile(snapshot));
        assertThat(assignment.snapshotId()).isEqualTo(snapshot.id());
        assertThat(assignment.firstAssignedRowId())
                .isEqualTo(table.snapshotManager().snapshot(snapshot.id() - 1).nextRowId());
        assertThat(assignment.nextRowId()).isEqualTo(snapshot.nextRowId());
        Map<String, ManifestEntry> previous = new HashMap<>();
        for (ManifestEntry entry :
                table.store().newScan().withSnapshot(snapshot.id() - 1).plan().files()) {
            previous.put(entry.file().fileName(), entry);
        }
        for (ManifestEntry entry : currentEntries(table)) {
            Range oldRange = previous.get(entry.file().fileName()).file().nonNullRowIdRange();
            Range newRange = entry.file().nonNullRowIdRange();
            assertThat(assignment.mapRowRange(entry.partition(), oldRange)).isEqualTo(newRange);
        }
    }

    @Test
    public void testReassignNullPartitionAcrossManifestGroups() throws Exception {
        createTableDefault();
        FileStoreTable table =
                getTableDefault()
                        .copy(
                                Collections.singletonMap(
                                        CoreOptions.ROW_TRACKING_PARTITION_GROUP_ON_COMMIT.key(),
                                        "false"));
        writeRowsInPartitions(table, null, 0, "a", 1);
        writeOneRow(table, "z", 2);
        writeOneRow(table, null, 3);

        BinaryRow nullPartition =
                new InternalRowSerializer(table.schema().logicalPartitionType())
                        .toBinaryRow(GenericRow.of((Object) null));
        String nullPartitionPath = table.store().pathFactory().getPartitionString(nullPartition);
        Map<String, List<Long>> beforeRowIds = rowIdsByPartition(table);
        assertThat(beforeRowIds)
                .containsEntry(nullPartitionPath, Arrays.asList(1L, 3L))
                .containsEntry("pt=a/", Collections.singletonList(0L))
                .containsEntry("pt=z/", Collections.singletonList(2L));

        DataEvolutionRowIdReassigner.Result result =
                new DataEvolutionRowIdReassigner(table)
                        .reassign("test-reassign-null-partition-row-id");

        assertPersistedPlan(table);
        assertThat(result.firstAssignedRowId).isEqualTo(4L);
        assertThat(result.nextRowId).isEqualTo(6L);
        assertThat(result.fileCount).isEqualTo(2L);
        assertThat(result.rowCount).isEqualTo(2L);
        assertThat(rowIdsByPartition(table))
                .containsEntry(nullPartitionPath, Arrays.asList(4L, 5L))
                .containsEntry("pt=a/", Collections.singletonList(0L))
                .containsEntry("pt=z/", Collections.singletonList(2L));
    }

    @Test
    public void testReassignRetriesWithLatestNextRowIdAfterConcurrentAppend() throws Exception {
        FileStoreTable table = createTableWithInterleavedPartitions();
        Snapshot before = table.snapshotManager().latestSnapshot();
        Map<String, SimpleStats> valueStatsBefore = valueStatsByFile(table);
        assertThat(before.nextRowId()).isEqualTo(5L);
        assertThat(valueStatsBefore.values())
                .allSatisfy(stats -> assertThat(stats).isNotEqualTo(SimpleStats.EMPTY_STATS));

        AtomicBoolean appended = new AtomicBoolean();
        DataEvolutionRowIdReassigner.Result result =
                new DataEvolutionRowIdReassigner(
                                table,
                                null,
                                () -> {
                                    if (appended.compareAndSet(false, true)) {
                                        try {
                                            writeOneRow(table, "c", 100);
                                        } catch (Exception e) {
                                            throw new RuntimeException(e);
                                        }
                                    }
                                })
                        .reassign("test-reassign-conflict-retry");

        assertThat(appended).isTrue();
        assertThat(result.reassigned).isTrue();
        assertThat(result.previousSnapshotId).isEqualTo(before.id() + 1);
        assertThat(result.newSnapshotId).isEqualTo(before.id() + 2);
        assertThat(result.firstAssignedRowId).isEqualTo(6L);
        assertThat(result.nextRowId).isEqualTo(11L);
        assertThat(result.fileCount).isEqualTo(5L);
        assertThat(result.rowCount).isEqualTo(5L);
        assertThat(rowIdsByPartition(table))
                .containsEntry("pt=a/", Arrays.asList(6L, 7L, 8L))
                .containsEntry("pt=b/", Arrays.asList(9L, 10L))
                .containsEntry("pt=c/", Collections.singletonList(5L));
        assertThat(valueStatsByFile(table)).containsAllEntriesOf(valueStatsBefore);
        assertThat(table.snapshotManager().latestSnapshot().nextRowId()).isEqualTo(11L);
        assertPersistedPlan(table);
        assertThat(planFileCount(table)).isEqualTo(2L);
        new LocalOrphanFilesClean(table, System.currentTimeMillis() + 2000).clean();
        assertThat(planFileCount(table)).isEqualTo(1L);
        assertPersistedPlan(table);
    }

    @Test
    public void testReassignLeavesDisjointConcurrentAppendOutOfPlan() throws Exception {
        FileStoreTable table = createTableWithInterleavedPartitions();
        Snapshot before = table.snapshotManager().latestSnapshot();

        AtomicBoolean appended = new AtomicBoolean();
        DataEvolutionRowIdReassigner.Result result =
                new DataEvolutionRowIdReassigner(
                                table,
                                null,
                                () -> {
                                    if (appended.compareAndSet(false, true)) {
                                        try {
                                            writeOneRow(table, "a", 100);
                                        } catch (Exception e) {
                                            throw new RuntimeException(e);
                                        }
                                    }
                                })
                        .reassign("test-reassign-append-planned-partition");

        assertThat(result.previousSnapshotId).isEqualTo(before.id() + 1);
        assertThat(result.newSnapshotId).isEqualTo(before.id() + 2);
        assertThat(result.firstAssignedRowId).isEqualTo(6L);
        assertThat(result.nextRowId).isEqualTo(11L);
        assertThat(result.fileCount).isEqualTo(5L);
        assertThat(result.rowCount).isEqualTo(5L);
        assertThat(rowIdsByPartition(table))
                .containsEntry("pt=a/", Arrays.asList(5L, 6L, 7L, 8L))
                .containsEntry("pt=b/", Arrays.asList(9L, 10L));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testReassignAbortsForPartiallyOverlappingConcurrentAppend(boolean compact)
            throws Exception {
        FileStoreTable table = createTableWithInterleavedPartitions();
        Snapshot before = table.snapshotManager().latestSnapshot();

        AtomicBoolean appended = new AtomicBoolean();
        assertThatThrownBy(
                        () ->
                                new DataEvolutionRowIdReassigner(
                                                table,
                                                null,
                                                () -> {
                                                    if (appended.compareAndSet(false, true)) {
                                                        try {
                                                            if (compact) {
                                                                compactManifests(table);
                                                            }
                                                            writePartialPayload(
                                                                    table,
                                                                    "a",
                                                                    4L,
                                                                    "overlap-4",
                                                                    "overlap-5");
                                                        } catch (Exception e) {
                                                            throw new RuntimeException(e);
                                                        }
                                                    }
                                                })
                                        .reassign("test-reassign-partially-overlapping-append"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("partially overlaps planned range");

        assertThat(appended).isTrue();
        assertThat(table.snapshotManager().latestSnapshot().id())
                .isEqualTo(before.id() + (compact ? 2 : 1));
    }

    @Test
    public void testReassignAfterCompactionAcrossPlannedRange() throws Exception {
        FileStoreTable table = createTableWithInterleavedPartitions();
        createBTreeIndex(table);
        DataEvolutionRowIdReassigner.Result result =
                reassignWithConcurrentWrites(table, t -> appendAndCompactLastRange(t, 5));

        assertThat(result.reassigned).isTrue();
        assertThat(expandedRowIdsByPartition(table))
                .containsEntry("pt=a/", Arrays.asList(6L, 7L, 8L, 9L))
                .containsEntry("pt=b/", Arrays.asList(10L, 11L));
        assertThat(readTableRows(table))
                .containsExactly("0|a|v0", "1|b|v1", "2|a|v2", "3|b|v3", "4|a|v4", "5|a|v5");
        // Only the five rows present before the append have BTree entries.
        assertThat(globalIndexRangesByPartition(table))
                .containsEntry(
                        "pt=a/", Arrays.asList(new Range(6, 6), new Range(7, 7), new Range(8, 8)))
                .containsEntry("pt=b/", Arrays.asList(new Range(10, 10), new Range(11, 11)));
        assertPersistedPlan(table);
    }

    @Test
    public void testReassignAfterRepeatedCompactionsAcrossPlannedRange() throws Exception {
        FileStoreTable table = createTableWithInterleavedPartitions();
        DataEvolutionRowIdReassigner.Result result =
                reassignWithConcurrentWrites(
                        table,
                        t -> {
                            appendAndCompactLastRange(t, 5);
                            // The second compaction deletes [4, 5] and adds [4, 6] before retry.
                            appendAndCompactLastRange(t, 6);
                        });

        assertThat(result.reassigned).isTrue();
        assertThat(expandedRowIdsByPartition(table))
                .containsEntry("pt=a/", Arrays.asList(7L, 8L, 9L, 10L, 11L))
                .containsEntry("pt=b/", Arrays.asList(12L, 13L));
        assertThat(readTableRows(table))
                .containsExactly(
                        "0|a|v0", "1|b|v1", "2|a|v2", "3|b|v3", "4|a|v4", "5|a|v5", "6|a|v6");
        assertPersistedPlan(table);
    }

    @Test
    public void testReassignAbortsForOverlappingAppendAfterCompaction() throws Exception {
        FileStoreTable table = createTableWithInterleavedPartitions();
        assertThatThrownBy(
                        () ->
                                reassignWithConcurrentWrites(
                                        table,
                                        t -> {
                                            appendAndCompactLastRange(t, 5);
                                            writePartialPayload(
                                                    t, "a", 4L, "updated-4", "updated-5");
                                        }))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("partially overlaps planned range");
        assertThat(table.snapshotManager().latestSnapshot().commitKind())
                .isEqualTo(Snapshot.CommitKind.APPEND);
    }

    @Test
    public void testReplanSkipsWhenCompactionLeavesNoFragmentedRanges() throws Exception {
        // Excluding the new contiguous run [4, 5] leaves only row 2 in partition a.
        FileStoreTable table =
                createTableWithPartiallyOverlappedPartitions()
                        .copy(
                                Collections.singletonMap(
                                        CoreOptions
                                                .DATA_EVOLUTION_REASSIGN_SKIP_CONTIGUOUS_ROW_COUNT
                                                .key(),
                                        "1"));
        DataEvolutionRowIdReassigner.Result result =
                reassignWithConcurrentWrites(table, t -> appendAndCompactLastRange(t, 5));

        assertThat(result.reassigned).isFalse();
        Snapshot latest = table.snapshotManager().latestSnapshot();
        assertThat(latest.commitKind()).isEqualTo(Snapshot.CommitKind.COMPACT);
        assertThat(result.newSnapshotId).isEqualTo(latest.id());
        assertThat(expandedRowIdsByPartition(table).get("pt=a/")).containsExactly(2L, 4L, 5L);
    }

    private DataEvolutionRowIdReassigner.Result reassignWithConcurrentWrites(
            FileStoreTable table, ThrowingConsumer<FileStoreTable, Exception> writes) {
        AtomicBoolean written = new AtomicBoolean();
        return new DataEvolutionRowIdReassigner(
                        table,
                        null,
                        () -> {
                            if (written.compareAndSet(false, true)) {
                                try {
                                    writes.accept(table);
                                } catch (Exception e) {
                                    throw new RuntimeException(e);
                                }
                            }
                        })
                .reassign("test-reassign-compacted-append");
    }

    private void appendAndCompactLastRange(FileStoreTable table, int id) throws Exception {
        // Row 4 belongs to the original plan. Each append extends its contiguous range.
        writeOneRow(table, "a", id);
        List<ManifestEntry> inputs =
                currentEntries(table).stream()
                        .filter(entry -> entry.file().nonNullFirstRowId() >= 4)
                        .sorted(Comparator.comparingLong(entry -> entry.file().nonNullFirstRowId()))
                        .collect(Collectors.toList());
        assertThat(inputs).hasSize(2);
        DataEvolutionNormalCompactTask task =
                new DataEvolutionNormalCompactTask(
                        inputs.get(0).partition(),
                        inputs.stream().map(ManifestEntry::file).collect(Collectors.toList()),
                        Collections.emptyList(),
                        false);
        try (BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
            commit.commit(Collections.singletonList(task.doCompact(table, "compact-worker")));
        }
    }

    @Test
    public void testReassignRetriesAfterConcurrentAppendMergesPlannedManifests() throws Exception {
        FileStoreTable originalTable = createTableWithPartiallyOverlappedPartitions();
        List<String> plannedManifestFiles = dataManifestFileNames(originalTable);
        assertThat(plannedManifestFiles).hasSizeGreaterThan(1);

        FileStoreTable table = withManifestMergeOnNextAppend(originalTable);
        Snapshot before = table.snapshotManager().latestSnapshot();

        AtomicBoolean merged = new AtomicBoolean();
        DataEvolutionRowIdReassigner.Result result =
                new DataEvolutionRowIdReassigner(
                                table,
                                null,
                                () -> {
                                    if (merged.compareAndSet(false, true)) {
                                        try {
                                            writeOneRow(table, "d", 100);
                                            Snapshot appendSnapshot =
                                                    table.snapshotManager().latestSnapshot();
                                            assertThat(appendSnapshot.commitKind())
                                                    .isEqualTo(Snapshot.CommitKind.APPEND);
                                            assertThat(dataManifestFileNames(table))
                                                    .doesNotContainAnyElementsOf(
                                                            plannedManifestFiles);
                                        } catch (Exception e) {
                                            throw new RuntimeException(e);
                                        }
                                    }
                                })
                        .reassign("test-reassign-append-manifest-merge");

        assertThat(merged).isTrue();
        assertThat(result.reassigned).isTrue();
        assertThat(result.previousSnapshotId).isEqualTo(before.id() + 1);
        assertThat(result.newSnapshotId).isEqualTo(before.id() + 2);
        assertThat(result.firstAssignedRowId).isEqualTo(6L);
        assertThat(result.nextRowId).isEqualTo(8L);
        assertThat(result.fileCount).isEqualTo(2L);
        assertThat(result.rowCount).isEqualTo(2L);
        assertThat(expandedRowIdsByPartition(table))
                .containsEntry("pt=a/", Arrays.asList(6L, 7L))
                .containsEntry("pt=b/", Collections.singletonList(3L))
                .containsEntry("pt=c/", Arrays.asList(0L, 1L))
                .containsEntry("pt=d/", Collections.singletonList(5L));
    }

    @Test
    public void testReassignKeepsHistoricalAddDeleteEntriesConsistent() throws Exception {
        FileStoreTable table = createTableWithInterleavedPartitions();
        FileEntry.Identifier compactedFile = compactOneFile(table, "pt=a/");
        long oldFirstRowId = assertAddDeleteEntriesConsistent(table, compactedFile);

        new DataEvolutionRowIdReassigner(table)
                .reassign("test-reassign-historical-add-delete-without-retry");

        assertThat(assertAddDeleteEntriesConsistent(table, compactedFile))
                .isNotEqualTo(oldFirstRowId);
        assertThat(readTableRows(table))
                .containsExactly("0|a|v0", "1|b|v1", "2|a|v2", "3|b|v3", "4|a|v4");
    }

    @ParameterizedTest
    @ValueSource(strings = {"none", "data", "manifest"})
    public void testReassignKeepsHistoricalEntriesConsistentAfterRetry(String compaction)
            throws Exception {
        FileStoreTable table = createTableWithInterleavedPartitions();
        FileEntry.Identifier compactedFile = compactOneFile(table, "pt=a/");
        long oldFirstRowId = assertAddDeleteEntriesConsistent(table, compactedFile);
        List<String> plannedManifestFiles = dataManifestFileNames(table);

        AtomicBoolean appended = new AtomicBoolean();
        new DataEvolutionRowIdReassigner(
                        table,
                        null,
                        () -> {
                            if (appended.compareAndSet(false, true)) {
                                try {
                                    if (compaction.equals("data")) {
                                        compactOneFile(table, "pt=a/");
                                    } else if (compaction.equals("manifest")) {
                                        compactManifests(table);
                                        assertThat(dataManifestFileNames(table))
                                                .doesNotContainAnyElementsOf(plannedManifestFiles);
                                    }
                                    writeOneRow(table, "c", 100);
                                } catch (Exception e) {
                                    throw new RuntimeException(e);
                                }
                            }
                        })
                .reassign("test-reassign-historical-add-delete");

        assertThat(appended).isTrue();
        if (!compaction.equals("manifest")) {
            assertThat(assertAddDeleteEntriesConsistent(table, compactedFile))
                    .isNotEqualTo(oldFirstRowId);
        }
        assertThat(rowIdsByPartition(table))
                .containsEntry("pt=a/", Arrays.asList(6L, 7L, 8L))
                .containsEntry("pt=b/", Arrays.asList(9L, 10L))
                .containsEntry("pt=c/", Collections.singletonList(5L));
        assertThat(readTableRows(table))
                .containsExactly("0|a|v0", "100|c|v100", "1|b|v1", "2|a|v2", "3|b|v3", "4|a|v4");
    }

    @ParameterizedTest
    @ValueSource(strings = {"a", "b"})
    void testReassignBeforeVideoBackfillCommit(String reassignedPartition) throws Exception {
        FileStoreTable table = createTableAndAddVideo();
        String originalFile = currentEntriesAtRange(table, "pt=a/", 0, 0).get(0).file().fileName();
        List<CommitMessage> pending = prepareVideo(table, 0);
        DataEvolutionRowIdReassigner.Result result =
                new DataEvolutionRowIdReassigner(
                                table, partitionPredicate(table, reassignedPartition))
                        .reassign();
        assertThat(result.newSnapshotId).isGreaterThan(result.previousSnapshotId);
        long afterReassign = table.latestSnapshot().get().id();
        if (reassignedPartition.equals("a")) {
            assertThatThrownBy(() -> commitDefault(pending))
                    .hasMessageContaining("Row ID existence conflict");
            assertThat(table.latestSnapshot().get().id()).isEqualTo(afterReassign);
            assertVideoBackfillRows(table, false);
            long newRowId =
                    currentEntries(table).stream()
                            .map(ManifestEntry::file)
                            .filter(file -> file.fileName().equals(originalFile))
                            .findFirst()
                            .get()
                            .nonNullFirstRowId();
            assertThat(newRowId).isGreaterThanOrEqualTo(5);
            commitDefault(prepareVideo(table, newRowId));
        } else {
            commitDefault(pending);
        }
        assertVideoBackfillRows(table, true);
    }

    @Test
    void testVideoBackfillCommitsAfterReassignPlanning() throws Exception {
        FileStoreTable table = createTableAndAddVideo();
        List<CommitMessage> pending = prepareVideo(table, 0);
        AtomicBoolean injected = new AtomicBoolean();
        DataEvolutionRowIdReassigner.Result result =
                new DataEvolutionRowIdReassigner(
                                table,
                                partitionPredicate(table, "a"),
                                () -> {
                                    if (injected.compareAndSet(false, true)) {
                                        try {
                                            commitDefault(pending);
                                        } catch (Exception e) {
                                            throw new RuntimeException(e);
                                        }
                                    }
                                })
                        .reassign();
        assertThat(injected).isTrue();
        assertThat(result.newSnapshotId).isGreaterThan(result.previousSnapshotId);
        assertVideoBackfillRows(table, true);
    }

    private FileStoreTable createTableAndAddVideo() throws Exception {
        createTableWithInterleavedPartitions();
        catalog.alterTable(
                identifier(),
                SchemaChange.addColumn("video", DataTypes.BYTES(), "__VIDEO_FRAME_FIELD"),
                false);
        return getTableDefault();
    }

    private List<CommitMessage> prepareVideo(FileStoreTable table, long firstRowId)
            throws Exception {
        long snapshot = table.latestSnapshot().get().id();
        java.nio.file.Path source = tempPath.resolve("source.mp4");
        java.nio.file.Files.write(source, VIDEO_PAYLOAD);
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (BatchTableWrite write =
                builder.newWrite()
                        .withWriteType(table.rowType().project(Arrays.asList("pt", "video")))) {
            VideoFrameDescriptor frame =
                    new VideoFrameDescriptor(
                            new Path(source.toUri()).toString(), 0, VIDEO_PAYLOAD.length, 7);
            write.write(
                    GenericRow.of(
                            BinaryString.fromString("a"),
                            Blob.fromDescriptor(UriReader.fromFile(LocalFileIO.create()), frame)));
            List<CommitMessage> messages = write.prepareCommit();
            assignFirstRowId(messages, firstRowId);
            messages.replaceAll(
                    message -> ((CommitMessageImpl) message).withCheckFromSnapshot(snapshot));
            return messages;
        }
    }

    private void assertVideoBackfillRows(FileStoreTable table, boolean backfilled)
            throws Exception {
        List<InternalRow> rows = read(table, Pair.of(CoreOptions.BLOB_AS_DESCRIPTOR, "true"));
        rows.sort((a, b) -> Integer.compare(a.getInt(1), b.getInt(1)));
        assertThat(rows).hasSize(5);
        for (int id = 0; id < 5; id++) {
            InternalRow row = rows.get(id);
            assertThat(row.getInt(1)).isEqualTo(id);
            assertThat(row.getString(2).toString()).isEqualTo("v" + id);
            if (backfilled && id == 0) {
                VideoFrameDescriptor descriptor =
                        (VideoFrameDescriptor) row.getBlob(3).toDescriptor();
                assertThat(descriptor.frameIndex()).isEqualTo(7 + id);
                assertThat(descriptor.uri()).endsWith(".video");
                assertThat(row.getBlob(3).toData()).isEqualTo(VIDEO_PAYLOAD);
            } else {
                assertThat(row.isNullAt(3)).isTrue();
            }
        }
    }

    @Test
    public void testReassignRetriesAfterConcurrentPartialColumnAppend() throws Exception {
        createTableDefault();
        FileStoreTable originalTable = getTableDefault();
        writeRows(originalTable, "a", 0, 1);
        writeOneRow(originalTable, "b", 2);
        writeRows(originalTable, "a", 3, 4);
        FileStoreTable table = originalTable;
        Snapshot before = table.snapshotManager().latestSnapshot();

        AtomicBoolean appended = new AtomicBoolean();
        DataEvolutionRowIdReassigner.Result result =
                new DataEvolutionRowIdReassigner(
                                table,
                                null,
                                () -> {
                                    if (appended.compareAndSet(false, true)) {
                                        try {
                                            writePartialPayload(
                                                    table, "a", 0L, "updated-0", "updated-1");
                                            List<ManifestEntry> sharedRangeEntries =
                                                    currentEntriesAtRange(table, "pt=a/", 0L, 1L);
                                            assertThat(sharedRangeEntries).hasSize(2);
                                            assertThat(
                                                            sharedRangeEntries
                                                                    .get(0)
                                                                    .file()
                                                                    .maxSequenceNumber())
                                                    .isNotEqualTo(
                                                            sharedRangeEntries
                                                                    .get(1)
                                                                    .file()
                                                                    .maxSequenceNumber());
                                            assertThat(
                                                            table.snapshotManager()
                                                                    .latestSnapshot()
                                                                    .nextRowId())
                                                    .isEqualTo(5L);
                                        } catch (Exception e) {
                                            throw new RuntimeException(e);
                                        }
                                    }
                                })
                        .reassign("test-reassign-partial-column-append");

        assertThat(appended).isTrue();
        assertThat(result.previousSnapshotId).isEqualTo(before.id() + 1);
        assertThat(result.newSnapshotId).isEqualTo(before.id() + 2);
        assertThat(result.firstAssignedRowId).isEqualTo(5L);
        assertThat(result.nextRowId).isEqualTo(9L);
        assertThat(result.fileCount).isEqualTo(3L);
        assertThat(result.rowCount).isEqualTo(4L);
        assertThat(rowIdsByPartition(table))
                .containsEntry("pt=a/", Arrays.asList(5L, 5L, 7L))
                .containsEntry("pt=b/", Collections.singletonList(2L));
        assertThat(readTableRows(table))
                .containsExactly("0|a|updated-0", "1|a|updated-1", "2|b|v2", "3|a|v3", "4|a|v4");
    }

    @Test
    public void testReassignAdvancesAcrossRepeatedAppendConflicts() throws Exception {
        FileStoreTable table = createTableWithInterleavedPartitions();
        Snapshot before = table.snapshotManager().latestSnapshot();

        AtomicInteger beforeCommits = new AtomicInteger();
        DataEvolutionRowIdReassigner.Result result =
                new DataEvolutionRowIdReassigner(
                                table,
                                null,
                                () -> {
                                    try {
                                        int attempt = beforeCommits.getAndIncrement();
                                        if (attempt == 0) {
                                            writeOneRow(table, "c", 100);
                                            writeOneRow(table, "d", 101);
                                        } else if (attempt == 1) {
                                            writeOneRow(table, "a", 102);
                                        }
                                    } catch (Exception e) {
                                        throw new RuntimeException(e);
                                    }
                                })
                        .reassign("test-reassign-multiple-append-conflicts");

        assertThat(beforeCommits).hasValue(3);
        assertThat(result.previousSnapshotId).isEqualTo(before.id() + 3);
        assertThat(result.newSnapshotId).isEqualTo(before.id() + 4);
        assertThat(result.firstAssignedRowId).isEqualTo(8L);
        assertThat(result.nextRowId).isEqualTo(13L);
        assertThat(result.fileCount).isEqualTo(5L);
        assertThat(result.rowCount).isEqualTo(5L);
        assertThat(rowIdsByPartition(table))
                .containsEntry("pt=a/", Arrays.asList(7L, 8L, 9L, 10L))
                .containsEntry("pt=b/", Arrays.asList(11L, 12L))
                .containsEntry("pt=c/", Collections.singletonList(5L))
                .containsEntry("pt=d/", Collections.singletonList(6L));
    }

    @Test
    public void testReassignUsesConfiguredRetryBudget() throws Exception {
        FileStoreTable table = createTableWithInterleavedPartitions();
        Map<String, String> retryOptions = new HashMap<>();
        retryOptions.put(CoreOptions.COMMIT_MAX_RETRIES.key(), "3");
        retryOptions.put(CoreOptions.COMMIT_MIN_RETRY_WAIT.key(), "0ms");
        retryOptions.put(CoreOptions.COMMIT_MAX_RETRY_WAIT.key(), "0ms");
        FileStoreTable configured = table.copy(retryOptions);

        AtomicInteger beforeCommits = new AtomicInteger();
        DataEvolutionRowIdReassigner.Result result =
                new DataEvolutionRowIdReassigner(
                                configured,
                                partitionPredicate(configured, "a"),
                                () -> {
                                    int attempt = beforeCommits.getAndIncrement();
                                    if (attempt < 3) {
                                        try {
                                            writeOneRow(
                                                    configured, "new-" + attempt, 100 + attempt);
                                        } catch (Exception e) {
                                            throw new RuntimeException(e);
                                        }
                                    }
                                })
                        .reassign("test-reassign-configured-retries");

        assertThat(beforeCommits).hasValue(4);
        assertThat(result.reassigned).isTrue();
        assertThat(result.fileCount).isEqualTo(3L);
        assertThat(result.rowCount).isEqualTo(3L);
        assertThat(rowIdsByPartition(configured).get("pt=a/")).containsExactly(8L, 9L, 10L);
    }

    @Test
    public void testReassignPartitionFilterAfterConcurrentAppendOutsideFilter() throws Exception {
        FileStoreTable table = createTableWithInterleavedPartitions();
        Snapshot before = table.snapshotManager().latestSnapshot();

        AtomicBoolean appended = new AtomicBoolean();
        DataEvolutionRowIdReassigner.Result result =
                new DataEvolutionRowIdReassigner(
                                table,
                                partitionPredicate(table, "a"),
                                () -> {
                                    if (appended.compareAndSet(false, true)) {
                                        try {
                                            writeOneRow(table, "c", 100);
                                        } catch (Exception e) {
                                            throw new RuntimeException(e);
                                        }
                                    }
                                })
                        .reassign("test-reassign-filter-after-append-conflict");

        assertThat(result.previousSnapshotId).isEqualTo(before.id() + 1);
        assertThat(result.newSnapshotId).isEqualTo(before.id() + 2);
        assertThat(result.firstAssignedRowId).isEqualTo(6L);
        assertThat(result.nextRowId).isEqualTo(9L);
        assertThat(result.fileCount).isEqualTo(3L);
        assertThat(result.rowCount).isEqualTo(3L);
        assertThat(rowIdsByPartition(table))
                .containsEntry("pt=a/", Arrays.asList(6L, 7L, 8L))
                .containsEntry("pt=b/", Arrays.asList(1L, 3L))
                .containsEntry("pt=c/", Collections.singletonList(5L));
    }

    @Test
    public void testReassignDoesNotExpandPlanForNewlyNonContiguousPartition() throws Exception {
        FileStoreTable table = createTableWithPartiallyOverlappedPartitions();
        Snapshot before = table.snapshotManager().latestSnapshot();

        AtomicBoolean appended = new AtomicBoolean();
        DataEvolutionRowIdReassigner.Result result =
                new DataEvolutionRowIdReassigner(
                                table,
                                null,
                                () -> {
                                    if (appended.compareAndSet(false, true)) {
                                        try {
                                            writeOneRow(table, "c", 100);
                                        } catch (Exception e) {
                                            throw new RuntimeException(e);
                                        }
                                    }
                                })
                        .reassign("test-reassign-append-new-partition");

        assertThat(result.previousSnapshotId).isEqualTo(before.id() + 1);
        assertThat(result.newSnapshotId).isEqualTo(before.id() + 2);
        assertThat(result.firstAssignedRowId).isEqualTo(6L);
        assertThat(result.nextRowId).isEqualTo(8L);
        assertThat(result.fileCount).isEqualTo(2L);
        assertThat(result.rowCount).isEqualTo(2L);
        assertThat(expandedRowIdsByPartition(table))
                .containsEntry("pt=a/", Arrays.asList(6L, 7L))
                .containsEntry("pt=b/", Collections.singletonList(3L))
                .containsEntry("pt=c/", Arrays.asList(0L, 1L, 5L));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testReassignAbortsAfterConcurrentOverwrite(boolean compact) throws Exception {
        FileStoreTable table = createTableWithInterleavedPartitions();
        Snapshot before = table.snapshotManager().latestSnapshot();

        AtomicBoolean overwritten = new AtomicBoolean();
        assertThatThrownBy(
                        () ->
                                new DataEvolutionRowIdReassigner(
                                                table,
                                                null,
                                                () -> {
                                                    if (overwritten.compareAndSet(false, true)) {
                                                        try {
                                                            if (compact) {
                                                                appendAndCompactLastRange(table, 5);
                                                            }
                                                            overwriteOneRow(table, "c", 100);
                                                        } catch (Exception e) {
                                                            throw new RuntimeException(e);
                                                        }
                                                    }
                                                })
                                        .reassign("test-reassign-overwrite-conflict"))
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining("OVERWRITE snapshot");

        assertThat(table.snapshotManager().latestSnapshot().id())
                .isEqualTo(before.id() + (compact ? 3 : 1));
        assertThat(table.snapshotManager().latestSnapshot().commitKind())
                .isEqualTo(Snapshot.CommitKind.OVERWRITE);
    }

    @Test
    public void testReassignContinuesAfterConcurrentAnalyze() throws Exception {
        FileStoreTable table = createTableWithInterleavedPartitions();
        Snapshot before = table.snapshotManager().latestSnapshot();

        AtomicBoolean analyzed = new AtomicBoolean();
        DataEvolutionRowIdReassigner.Result result =
                new DataEvolutionRowIdReassigner(
                                table,
                                null,
                                () -> {
                                    if (analyzed.compareAndSet(false, true)) {
                                        try {
                                            updateStatistics(table);
                                        } catch (Exception e) {
                                            throw new RuntimeException(e);
                                        }
                                    }
                                })
                        .reassign("test-reassign-analyze-conflict");

        assertThat(result.previousSnapshotId).isEqualTo(before.id() + 1);
        assertThat(result.newSnapshotId).isEqualTo(before.id() + 2);
        assertThat(result.firstAssignedRowId).isEqualTo(5L);
        assertThat(result.nextRowId).isEqualTo(10L);
        assertThat(table.snapshotManager().latestSnapshot().statistics()).isNotNull();
        assertThat(table.snapshotManager().latestSnapshot().commitKind())
                .isEqualTo(Snapshot.CommitKind.OVERWRITE);
    }

    @Test
    public void testReassignMultiRowFilesByPartition() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();
        writeRows(table, "a", 0, 1);
        writeRows(table, "b", 2, 3);
        writeRows(table, "a", 4, 5);

        assertThat(table.snapshotManager().latestSnapshot().nextRowId()).isEqualTo(6L);

        DataEvolutionRowIdReassigner.Result result =
                new DataEvolutionRowIdReassigner(table).reassign("test-reassign-multi-row");

        assertThat(result.firstAssignedRowId).isEqualTo(6L);
        assertThat(result.nextRowId).isEqualTo(10L);
        assertThat(result.fileCount).isEqualTo(2L);
        assertThat(result.rowCount).isEqualTo(4L);
        Map<String, List<Long>> rowIdsByPartition = expandedRowIdsByPartition(table);
        assertThat(rowIdsByPartition).hasSize(2);
        assertThat(rowIdsByPartition).containsEntry("pt=a/", Arrays.asList(6L, 7L, 8L, 9L));
        assertThat(rowIdsByPartition).containsEntry("pt=b/", Arrays.asList(2L, 3L));
    }

    @Test
    public void testReassignOnlyOverlappingPartitions() throws Exception {
        FileStoreTable table = createTableWithPartiallyOverlappedPartitions();
        createBTreeIndex(table);

        assertThat(table.snapshotManager().latestSnapshot().nextRowId()).isEqualTo(5L);

        DataEvolutionRowIdReassigner.Result result =
                new DataEvolutionRowIdReassigner(table).reassign("test-reassign-partial-row-id");

        assertThat(result.firstAssignedRowId).isEqualTo(5L);
        assertThat(result.nextRowId).isEqualTo(7L);
        assertThat(result.fileCount).isEqualTo(2L);
        assertThat(result.rowCount).isEqualTo(2L);
        assertThat(result.indexFileCount).isEqualTo(2L);

        Map<String, List<Long>> rowIdsByPartition = expandedRowIdsByPartition(table);
        assertThat(rowIdsByPartition).containsEntry("pt=a/", Arrays.asList(5L, 6L));
        assertThat(rowIdsByPartition).containsEntry("pt=b/", Collections.singletonList(3L));
        assertThat(rowIdsByPartition).containsEntry("pt=c/", Arrays.asList(0L, 1L));
        assertThat(globalIndexRanges(table))
                .containsExactly(
                        new Range(0, 1),
                        new Range(0, 1),
                        new Range(3, 3),
                        new Range(5, 5),
                        new Range(6, 6));

        Predicate oldPartitionPredicate =
                new PredicateBuilder(table.rowType()).equal(table.rowType().getFieldIndex("id"), 1);
        assertThat(readPayloads(table, oldPartitionPredicate)).containsExactly("v1");
        Predicate reassignedPartitionPredicate =
                new PredicateBuilder(table.rowType()).equal(table.rowType().getFieldIndex("id"), 4);
        assertThat(readPayloads(table, reassignedPartitionPredicate)).containsExactly("v4");
    }

    @Test
    public void testReassignOnlyOuterPartitionWhenInnerRangeCanStay() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();
        writeOneRow(table, "a", 0);
        writeOneRow(table, "b", 1);
        writeOneRow(table, "c", 2);
        writeOneRow(table, "c", 3);
        writeOneRow(table, "d", 4);
        writeOneRow(table, "d", 5);
        writeOneRow(table, "b", 6);

        DataEvolutionRowIdReassigner.Result result =
                new DataEvolutionRowIdReassigner(table).reassign("test-reassign-only-b-row-id");

        assertThat(result.firstAssignedRowId).isEqualTo(7L);
        assertThat(result.nextRowId).isEqualTo(9L);
        assertThat(result.fileCount).isEqualTo(2L);
        assertThat(result.rowCount).isEqualTo(2L);

        assertThat(rowIdsByPartition(table))
                .containsEntry("pt=a/", Collections.singletonList(0L))
                .containsEntry("pt=b/", Arrays.asList(7L, 8L))
                .containsEntry("pt=c/", Arrays.asList(2L, 3L))
                .containsEntry("pt=d/", Arrays.asList(4L, 5L));
    }

    @Test
    public void testPartitionFilterOnlyReassignsSelectedPartitions() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();
        writeOneRow(table, "a", 0);
        writeOneRow(table, "b", 1);
        writeOneRow(table, "c", 2);
        writeOneRow(table, "c", 3);
        writeOneRow(table, "d", 4);
        writeOneRow(table, "d", 5);
        writeOneRow(table, "b", 6);

        DataEvolutionRowIdReassigner.Result cResult =
                new DataEvolutionRowIdReassigner(table, partitionPredicate(table, "c"))
                        .reassign("test-filter-c-row-id");

        assertThat(cResult.reassigned).isFalse();
        assertThat(table.snapshotManager().latestSnapshot().nextRowId()).isEqualTo(7L);
        assertThat(rowIdsByPartition(table))
                .containsEntry("pt=a/", Collections.singletonList(0L))
                .containsEntry("pt=b/", Arrays.asList(1L, 6L))
                .containsEntry("pt=c/", Arrays.asList(2L, 3L))
                .containsEntry("pt=d/", Arrays.asList(4L, 5L));

        DataEvolutionRowIdReassigner.Result bResult =
                new DataEvolutionRowIdReassigner(table, partitionPredicate(table, "b"))
                        .reassign("test-filter-b-row-id");

        assertThat(bResult.reassigned).isTrue();
        assertThat(bResult.firstAssignedRowId).isEqualTo(7L);
        assertThat(bResult.nextRowId).isEqualTo(9L);
        assertThat(bResult.fileCount).isEqualTo(2L);
        assertThat(bResult.rowCount).isEqualTo(2L);
        assertThat(rowIdsByPartition(table))
                .containsEntry("pt=a/", Collections.singletonList(0L))
                .containsEntry("pt=b/", Arrays.asList(7L, 8L))
                .containsEntry("pt=c/", Arrays.asList(2L, 3L))
                .containsEntry("pt=d/", Arrays.asList(4L, 5L));
    }

    @Test
    public void testReassignReusesUnaffectedManifestFiles() throws Exception {
        FileStoreTable table = createTableWithPartiallyOverlappedPartitions();
        Map<String, Set<String>> partitionsByManifest = currentPartitionsByManifest(table);
        List<String> unaffectedManifests = new ArrayList<>();
        List<String> affectedManifests = new ArrayList<>();
        for (Map.Entry<String, Set<String>> entry : partitionsByManifest.entrySet()) {
            if (!entry.getValue().contains("pt=a/")) {
                unaffectedManifests.add(entry.getKey());
            }
            if (entry.getValue().contains("pt=a/")) {
                affectedManifests.add(entry.getKey());
            }
        }
        assertThat(unaffectedManifests).isNotEmpty();
        assertThat(affectedManifests).isNotEmpty();

        new DataEvolutionRowIdReassigner(table).reassign("test-reassign-reuse-manifest");

        List<String> afterManifestFiles = dataManifestFileNames(table);
        assertThat(afterManifestFiles).containsAll(unaffectedManifests);
        assertThat(afterManifestFiles).doesNotContainAnyElementsOf(affectedManifests);
    }

    @Test
    public void testReassignRewritesDataManifestsInParallel() throws Exception {
        FileStoreTable originalTable = createTableWithInterleavedPartitions();
        assertThat(dataManifestFileNames(originalTable)).hasSizeGreaterThan(1);
        FileStoreTable table =
                originalTable.copy(
                        Collections.singletonMap(CoreOptions.SCAN_MANIFEST_PARALLELISM.key(), "2"));

        CountDownLatch twoRewritesStarted = new CountDownLatch(2);
        CountDownLatch releaseRewrites = new CountDownLatch(1);
        AtomicInteger startedRewriteCount = new AtomicInteger();
        ExecutorService executor = Executors.newSingleThreadExecutor();
        Future<DataEvolutionRowIdReassigner.Result> future =
                executor.submit(
                        () ->
                                new DataEvolutionRowIdReassigner(
                                                table,
                                                null,
                                                () -> {},
                                                ignored -> {
                                                    startedRewriteCount.incrementAndGet();
                                                    twoRewritesStarted.countDown();
                                                    try {
                                                        if (!releaseRewrites.await(
                                                                30, TimeUnit.SECONDS)) {
                                                            throw new AssertionError(
                                                                    "Timed out waiting to release manifest rewrites.");
                                                        }
                                                    } catch (InterruptedException e) {
                                                        Thread.currentThread().interrupt();
                                                        throw new RuntimeException(e);
                                                    }
                                                })
                                        .reassign("test-parallel-manifest-rewrite"));

        boolean rewritesOverlapped;
        int startedBeforeRelease;
        try {
            rewritesOverlapped = twoRewritesStarted.await(10, TimeUnit.SECONDS);
            startedBeforeRelease = startedRewriteCount.get();
        } finally {
            releaseRewrites.countDown();
        }

        try {
            DataEvolutionRowIdReassigner.Result result = future.get(30, TimeUnit.SECONDS);
            assertThat(result.fileCount).isEqualTo(5L);
            assertThat(rowIdsByPartition(table))
                    .containsEntry("pt=a/", Arrays.asList(5L, 6L, 7L))
                    .containsEntry("pt=b/", Arrays.asList(8L, 9L));
        } finally {
            executor.shutdownNow();
        }
        assertThat(rewritesOverlapped).isTrue();
        assertThat(startedBeforeRelease).isEqualTo(2);
    }

    @Test
    public void testReassignDoesNotCommitWhenParallelManifestRewriteFails() throws Exception {
        FileStoreTable originalTable = createTableWithInterleavedPartitions();
        FileStoreTable table =
                originalTable.copy(
                        Collections.singletonMap(CoreOptions.SCAN_MANIFEST_PARALLELISM.key(), "2"));
        Snapshot before = table.snapshotManager().latestSnapshot();
        AtomicBoolean failureInjected = new AtomicBoolean();

        assertThatThrownBy(
                        () ->
                                new DataEvolutionRowIdReassigner(
                                                table,
                                                null,
                                                () -> {},
                                                ignored -> {
                                                    if (failureInjected.compareAndSet(
                                                            false, true)) {
                                                        throw new IllegalStateException(
                                                                "Injected manifest rewrite failure.");
                                                    }
                                                })
                                        .reassign("test-failed-parallel-manifest-rewrite"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Injected manifest rewrite failure.");

        assertThat(failureInjected).isTrue();
        assertThat(table.snapshotManager().latestSnapshot().id()).isEqualTo(before.id());
        assertThat(rowIdsByPartition(table))
                .containsEntry("pt=a/", Arrays.asList(0L, 2L, 4L))
                .containsEntry("pt=b/", Arrays.asList(1L, 3L));
    }

    @Test
    public void testReassignStreamsManifestRewritesWithoutPopulatingCache() throws Exception {
        FileStoreTable originalTable = createTableWithInterleavedPartitions();
        FileStoreTable table =
                originalTable.copy(
                        Collections.singletonMap(CoreOptions.SCAN_MANIFEST_PARALLELISM.key(), "2"));
        List<String> originalManifestFiles = dataManifestFileNames(table);
        assertThat(originalManifestFiles).hasSizeGreaterThan(1);
        SegmentsCache<Path> manifestCache =
                new SegmentsCache<>(1024, MemorySize.ofMebiBytes(64), Long.MAX_VALUE, null, false);
        table.setManifestCache(manifestCache);

        DataEvolutionRowIdReassigner.Result result =
                new DataEvolutionRowIdReassigner(table)
                        .reassign("test-streaming-manifest-rewrite-with-cache");

        Set<String> currentManifestFiles = new HashSet<>(dataManifestFileNames(table));
        List<String> replacedManifestFiles = new ArrayList<>();
        for (String fileName : originalManifestFiles) {
            if (!currentManifestFiles.contains(fileName)) {
                replacedManifestFiles.add(fileName);
                assertThat(
                                manifestCache.getIfPresents(
                                        table.store().pathFactory().toManifestFilePath(fileName)))
                        .isNull();
            }
        }
        assertThat(replacedManifestFiles).isNotEmpty();
        assertThat(result.fileCount).isEqualTo(5L);
        assertThat(rowIdsByPartition(table))
                .containsEntry("pt=a/", Arrays.asList(5L, 6L, 7L))
                .containsEntry("pt=b/", Arrays.asList(8L, 9L));
    }

    @Test
    public void testReassignDoesNotCompactManifests() throws Exception {
        testReassignSkipsManifestOptimization(false);
    }

    @Test
    public void testReassignDoesNotSortManifests() throws Exception {
        testReassignSkipsManifestOptimization(true);
    }

    private void testReassignSkipsManifestOptimization(boolean manifestSortEnabled)
            throws Exception {
        FileStoreTable table = createTableWithPartiallyOverlappedPartitions();
        Map<String, Set<String>> partitionsByManifest = currentPartitionsByManifest(table);
        List<String> unaffectedManifests = new ArrayList<>();
        for (Map.Entry<String, Set<String>> entry : partitionsByManifest.entrySet()) {
            if (!entry.getValue().contains("pt=a/")) {
                unaffectedManifests.add(entry.getKey());
            }
        }
        assertThat(unaffectedManifests).isNotEmpty();

        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.MANIFEST_SORT_ENABLED.key(), Boolean.toString(manifestSortEnabled));
        options.put(CoreOptions.MANIFEST_MERGE_MIN_COUNT.key(), "1");
        options.put(CoreOptions.MANIFEST_FULL_COMPACTION_FILE_SIZE.key(), "1B");
        FileStoreTable configured = table.copy(options);

        new DataEvolutionRowIdReassigner(configured)
                .reassign(
                        manifestSortEnabled
                                ? "test-reassign-with-manifest-sort"
                                : "test-reassign-with-manifest-compaction");

        assertThat(dataManifestFileNames(configured)).containsAll(unaffectedManifests);
    }

    @Test
    public void testSkipWhenPartitionRowIdsAreContiguous() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();
        writeRows(table, "a", 0, 1);
        writeRows(table, "a", 2);
        writeRows(table, "b", 3, 4);

        assertThat(table.snapshotManager().latestSnapshot().id()).isEqualTo(3L);
        assertThat(table.snapshotManager().latestSnapshot().nextRowId()).isEqualTo(5L);

        DataEvolutionRowIdReassigner.Result result =
                new DataEvolutionRowIdReassigner(table).reassign("test-skip-row-id");

        assertThat(result.reassigned).isFalse();
        assertThat(result.skipReason).isEqualTo("no partition requires row-id reassignment");
        assertThat(result.previousSnapshotId).isEqualTo(3L);
        assertThat(result.newSnapshotId).isEqualTo(3L);
        assertThat(result.firstAssignedRowId).isEqualTo(5L);
        assertThat(result.nextRowId).isEqualTo(5L);
        assertThat(result.fileCount).isEqualTo(0L);
        assertThat(result.rowCount).isEqualTo(0L);
        assertThat(result.indexFileCount).isEqualTo(0L);
        assertThat(table.snapshotManager().latestSnapshot().id()).isEqualTo(3L);
        assertThat(expandedRowIdsByPartition(table))
                .containsEntry("pt=a/", Arrays.asList(0L, 1L, 2L))
                .containsEntry("pt=b/", Arrays.asList(3L, 4L));
    }

    @Test
    public void testExcludeLargeContiguousRunFromReassignment() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();
        writeOneRow(table, "seed", -1);
        InternalRowSerializer partitionSerializer =
                new InternalRowSerializer(table.schema().logicalPartitionType());
        replaceWithManifestEntries(
                table,
                Arrays.asList(
                        manifestEntry(partitionSerializer, "a", "a-long-1.parquet", 0, 5),
                        manifestEntry(partitionSerializer, "a", "a-long-2.parquet", 6, 11),
                        manifestEntry(partitionSerializer, "a", "a-short-1.parquet", 20, 21),
                        manifestEntry(partitionSerializer, "a", "a-short-2.parquet", 30, 31),
                        manifestEntry(partitionSerializer, "b", "b.parquet", 40, 41)),
                42L);

        FileStoreTable configured =
                table.copy(
                        Collections.singletonMap(
                                CoreOptions.DATA_EVOLUTION_REASSIGN_SKIP_CONTIGUOUS_ROW_COUNT.key(),
                                "10"));
        DataEvolutionRowIdReassigner.Result result =
                new DataEvolutionRowIdReassigner(configured)
                        .reassign("test-exclude-large-contiguous-run");

        assertThat(result.reassigned).isTrue();
        assertThat(result.firstAssignedRowId).isEqualTo(42L);
        assertThat(result.nextRowId).isEqualTo(46L);
        assertThat(result.fileCount).isEqualTo(2L);
        assertThat(result.rowCount).isEqualTo(4L);
        assertThat(expandedRowIdsByPartition(configured))
                .containsEntry(
                        "pt=a/",
                        Arrays.asList(
                                0L, 1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L, 9L, 10L, 11L, 42L, 43L, 44L,
                                45L))
                .containsEntry("pt=b/", Arrays.asList(40L, 41L));

        DataEvolutionRowIdReassigner.Result secondResult =
                new DataEvolutionRowIdReassigner(configured)
                        .reassign("test-exclude-large-contiguous-run-again");
        assertThat(secondResult.reassigned).isFalse();
        assertThat(secondResult.skipReason).isEqualTo("no partition requires row-id reassignment");
        assertThat(secondResult.firstAssignedRowId).isEqualTo(46L);
        assertThat(secondResult.nextRowId).isEqualTo(46L);
    }

    @Test
    public void testContiguousRunAtThresholdStillReassigned() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();
        writeOneRow(table, "seed", -1);
        InternalRowSerializer partitionSerializer =
                new InternalRowSerializer(table.schema().logicalPartitionType());
        replaceWithManifestEntries(
                table,
                Arrays.asList(
                        manifestEntry(partitionSerializer, "a", "a-boundary-1.parquet", 0, 4),
                        manifestEntry(partitionSerializer, "a", "a-boundary-2.parquet", 5, 9),
                        manifestEntry(partitionSerializer, "a", "a-short.parquet", 20, 21)),
                22L);

        FileStoreTable configured =
                table.copy(
                        Collections.singletonMap(
                                CoreOptions.DATA_EVOLUTION_REASSIGN_SKIP_CONTIGUOUS_ROW_COUNT.key(),
                                "10"));
        DataEvolutionRowIdReassigner.Result result =
                new DataEvolutionRowIdReassigner(configured)
                        .reassign("test-retain-threshold-contiguous-run");

        assertThat(result.reassigned).isTrue();
        assertThat(result.firstAssignedRowId).isEqualTo(22L);
        assertThat(result.nextRowId).isEqualTo(34L);
        assertThat(result.fileCount).isEqualTo(3L);
        assertThat(result.rowCount).isEqualTo(12L);
        assertThat(expandedRowIdsByPartition(configured).get("pt=a/"))
                .containsExactly(22L, 23L, 24L, 25L, 26L, 27L, 28L, 29L, 30L, 31L, 32L, 33L);
    }

    @Test
    public void testZeroThresholdDisablesLargeContiguousRunFiltering() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();
        writeOneRow(table, "seed", -1);
        InternalRowSerializer partitionSerializer =
                new InternalRowSerializer(table.schema().logicalPartitionType());
        replaceWithManifestEntries(
                table,
                Arrays.asList(
                        manifestEntry(partitionSerializer, "a", "a-long-1.parquet", 0, 5),
                        manifestEntry(partitionSerializer, "a", "a-long-2.parquet", 6, 11),
                        manifestEntry(partitionSerializer, "a", "a-short-1.parquet", 20, 21),
                        manifestEntry(partitionSerializer, "a", "a-short-2.parquet", 30, 31),
                        manifestEntry(partitionSerializer, "b", "b.parquet", 40, 41)),
                42L);

        FileStoreTable configured =
                table.copy(
                        Collections.singletonMap(
                                CoreOptions.DATA_EVOLUTION_REASSIGN_SKIP_CONTIGUOUS_ROW_COUNT.key(),
                                "0"));
        DataEvolutionRowIdReassigner.Result result =
                new DataEvolutionRowIdReassigner(configured)
                        .reassign("test-disable-contiguous-run-filtering");

        assertThat(result.reassigned).isTrue();
        assertThat(result.firstAssignedRowId).isEqualTo(42L);
        assertThat(result.nextRowId).isEqualTo(58L);
        assertThat(result.fileCount).isEqualTo(4L);
        assertThat(result.rowCount).isEqualTo(16L);
        assertThat(expandedRowIdsByPartition(configured))
                .containsEntry(
                        "pt=a/",
                        Arrays.asList(
                                42L, 43L, 44L, 45L, 46L, 47L, 48L, 49L, 50L, 51L, 52L, 53L, 54L,
                                55L, 56L, 57L))
                .containsEntry("pt=b/", Arrays.asList(40L, 41L));
    }

    @Test
    public void testAllLargeContiguousRunsCanBeExcluded() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();
        writeOneRow(table, "seed", -1);
        InternalRowSerializer partitionSerializer =
                new InternalRowSerializer(table.schema().logicalPartitionType());
        replaceWithManifestEntries(
                table,
                Arrays.asList(
                        manifestEntry(partitionSerializer, "a", "a-first-1.parquet", 0, 5),
                        manifestEntry(partitionSerializer, "a", "a-first-2.parquet", 6, 11),
                        manifestEntry(partitionSerializer, "a", "a-second-1.parquet", 20, 25),
                        manifestEntry(partitionSerializer, "a", "a-second-2.parquet", 26, 31)),
                32L);

        FileStoreTable configured =
                table.copy(
                        Collections.singletonMap(
                                CoreOptions.DATA_EVOLUTION_REASSIGN_SKIP_CONTIGUOUS_ROW_COUNT.key(),
                                "10"));
        DataEvolutionRowIdReassigner.Result result =
                new DataEvolutionRowIdReassigner(configured)
                        .reassign("test-exclude-all-large-contiguous-runs");

        assertThat(result.reassigned).isFalse();
        assertThat(result.skipReason).isEqualTo("no partition requires row-id reassignment");
        assertThat(expandedRowIdsByPartition(configured).get("pt=a/"))
                .containsExactly(
                        0L, 1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L, 9L, 10L, 11L, 20L, 21L, 22L, 23L, 24L,
                        25L, 26L, 27L, 28L, 29L, 30L, 31L);
    }

    @Test
    public void testSingleRetainedRunIsNotReassigned() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();
        writeOneRow(table, "seed", -1);
        InternalRowSerializer partitionSerializer =
                new InternalRowSerializer(table.schema().logicalPartitionType());
        replaceWithManifestEntries(
                table,
                Arrays.asList(
                        manifestEntry(partitionSerializer, "a", "a-large-1.parquet", 0, 7),
                        manifestEntry(partitionSerializer, "a", "a-large-2.parquet", 8, 15),
                        manifestEntry(partitionSerializer, "a", "a-short.parquet", 30, 31),
                        manifestEntry(partitionSerializer, "b", "b-adjacent.parquet", 16, 17)),
                32L);

        FileStoreTable configured =
                table.copy(
                        Collections.singletonMap(
                                CoreOptions.DATA_EVOLUTION_REASSIGN_SKIP_CONTIGUOUS_ROW_COUNT.key(),
                                "10"));
        DataEvolutionRowIdReassigner.Result result =
                new DataEvolutionRowIdReassigner(configured).reassign("test-single-retained-run");

        assertThat(result.reassigned).isFalse();
        assertThat(result.skipReason).isEqualTo("no partition requires row-id reassignment");
        assertThat(result.firstAssignedRowId).isEqualTo(32L);
        assertThat(result.nextRowId).isEqualTo(32L);
        assertThat(result.fileCount).isEqualTo(0L);
        assertThat(result.rowCount).isEqualTo(0L);
        assertThat(expandedRowIdsByPartition(configured))
                .containsEntry(
                        "pt=a/",
                        Arrays.asList(
                                0L, 1L, 2L, 3L, 4L, 5L, 6L, 7L, 8L, 9L, 10L, 11L, 12L, 13L, 14L,
                                15L, 30L, 31L))
                .containsEntry("pt=b/", Arrays.asList(16L, 17L));
    }

    @Test
    public void testSkipUnpartitionedTable() throws Exception {
        Identifier identifier = Identifier.create(database, "unpartitioned_table");
        catalog.createTable(identifier, unpartitionedSchema(), false);
        FileStoreTable table = getTable(identifier);
        writeUnpartitionedRows(table, 0, 1, 2);

        assertThat(table.snapshotManager().latestSnapshot().id()).isEqualTo(1L);
        assertThat(table.snapshotManager().latestSnapshot().nextRowId()).isEqualTo(3L);

        DataEvolutionRowIdReassigner.Result result =
                new DataEvolutionRowIdReassigner(table).reassign("test-skip-unpartitioned-row-id");

        assertThat(result.reassigned).isFalse();
        assertThat(result.skipReason).isEqualTo("table is not partitioned");
        assertThat(result.previousSnapshotId).isEqualTo(1L);
        assertThat(result.newSnapshotId).isEqualTo(1L);
        assertThat(result.firstAssignedRowId).isEqualTo(3L);
        assertThat(result.nextRowId).isEqualTo(3L);
        assertThat(result.fileCount).isEqualTo(0L);
        assertThat(result.rowCount).isEqualTo(0L);
        assertThat(result.indexFileCount).isEqualTo(0L);
        assertThat(table.snapshotManager().latestSnapshot().id()).isEqualTo(1L);
    }

    @Test
    public void testReassignGlobalIndexRowRanges() throws Exception {
        FileStoreTable table = createTableWithInterleavedPartitions();
        createBTreeIndex(table);

        assertThat(table.snapshotManager().latestSnapshot().nextRowId()).isEqualTo(5L);

        DataEvolutionRowIdReassigner.Result result =
                new DataEvolutionRowIdReassigner(table).reassign("test-reassign-row-id-index");

        assertThat(result.firstAssignedRowId).isEqualTo(5L);
        assertThat(result.nextRowId).isEqualTo(10L);
        assertThat(result.indexFileCount).isEqualTo(5L);

        List<Range> indexRanges = globalIndexRanges(table);
        assertThat(indexRanges)
                .containsExactly(
                        new Range(5, 5),
                        new Range(6, 6),
                        new Range(7, 7),
                        new Range(8, 8),
                        new Range(9, 9));

        Predicate predicate =
                new PredicateBuilder(table.rowType()).equal(table.rowType().getFieldIndex("id"), 4);
        assertThat(readPayloads(table, predicate)).containsExactly("v4");

        DataEvolutionRowIdReassigner.Result secondResult =
                new DataEvolutionRowIdReassigner(table).reassign("test-reassign-row-id-index-2");

        assertThat(secondResult.reassigned).isFalse();
        assertThat(secondResult.previousSnapshotId).isEqualTo(7L);
        assertThat(secondResult.newSnapshotId).isEqualTo(7L);
        assertThat(secondResult.firstAssignedRowId).isEqualTo(10L);
        assertThat(secondResult.nextRowId).isEqualTo(10L);
        assertThat(secondResult.fileCount).isEqualTo(0L);
        assertThat(secondResult.rowCount).isEqualTo(0L);
        assertThat(secondResult.indexFileCount).isEqualTo(0L);
        assertThat(globalIndexRanges(table))
                .containsExactly(
                        new Range(5, 5),
                        new Range(6, 6),
                        new Range(7, 7),
                        new Range(8, 8),
                        new Range(9, 9));
        assertThat(readPayloads(table, predicate)).containsExactly("v4");
    }

    @Test
    public void testReassignPreservesGlobalIndexSourceMeta() throws Exception {
        FileStoreTable table = createTableWithInterleavedPartitions();
        createBTreeIndex(table);
        long scanSnapshotId = table.snapshotManager().latestSnapshot().id();
        setGlobalIndexSourceMeta(table, scanSnapshotId);

        new DataEvolutionRowIdReassigner(table).reassign("test-preserve-index-source-meta");

        List<IndexManifestEntry> entries = table.store().newIndexFileHandler().scanEntries();
        assertThat(entries).isNotEmpty();
        assertThat(entries)
                .allSatisfy(
                        entry ->
                                assertThat(
                                                DataEvolutionIndexSourceMeta.fromIndexFile(
                                                                entry.indexFile())
                                                        .scanSnapshotId())
                                        .isEqualTo(scanSnapshotId));
    }

    @Test
    public void testReassignKeepsConcurrentDisjointGlobalIndexRange() throws Exception {
        FileStoreTable table = createTableWithInterleavedPartitions();
        createBTreeIndex(table);
        Snapshot before = table.snapshotManager().latestSnapshot();

        AtomicBoolean indexed = new AtomicBoolean();
        DataEvolutionRowIdReassigner.Result result =
                new DataEvolutionRowIdReassigner(
                                table,
                                null,
                                () -> {
                                    if (indexed.compareAndSet(false, true)) {
                                        try {
                                            writeOneRow(table, "a", 100);
                                            appendGlobalIndexRange(table, "pt=a/", new Range(5, 5));
                                        } catch (Exception e) {
                                            throw new RuntimeException(e);
                                        }
                                    }
                                })
                        .reassign("test-reassign-disjoint-global-index");

        assertThat(indexed).isTrue();
        assertThat(result.previousSnapshotId).isEqualTo(before.id() + 1);
        assertThat(result.newSnapshotId).isEqualTo(before.id() + 2);
        assertThat(result.firstAssignedRowId).isEqualTo(6L);
        assertThat(result.nextRowId).isEqualTo(11L);
        assertThat(result.indexFileCount).isEqualTo(5L);
        assertThat(globalIndexRanges(table))
                .containsExactly(
                        new Range(5, 5),
                        new Range(6, 6),
                        new Range(7, 7),
                        new Range(8, 8),
                        new Range(9, 9),
                        new Range(10, 10));
        assertThat(readTableRows(table))
                .containsExactly("0|a|v0", "100|a|v100", "1|b|v1", "2|a|v2", "3|b|v3", "4|a|v4");
    }

    @Test
    public void testDropUnsafeGlobalIndexEntryWhenRangeCannotBeRewrittenByMetadataOnly()
            throws Exception {
        FileStoreTable table = createTableWithInterleavedPartitions();
        createBTreeIndex(table);
        replaceGlobalIndexRangesWithPartitionSpanningRanges(table);
        Snapshot before = table.snapshotManager().latestSnapshot();

        assertThat(globalIndexRanges(table))
                .containsExactly(
                        new Range(0, 4),
                        new Range(0, 4),
                        new Range(0, 4),
                        new Range(1, 3),
                        new Range(1, 3));

        DataEvolutionRowIdReassigner.Result result =
                new DataEvolutionRowIdReassigner(table)
                        .reassign("test-drop-unsafe-sparse-index-range-entry");

        assertThat(result.reassigned).isTrue();
        assertThat(result.skipReason).isNull();
        assertThat(result.previousSnapshotId).isEqualTo(before.id());
        assertThat(result.newSnapshotId).isEqualTo(before.id() + 1);
        assertThat(result.firstAssignedRowId).isEqualTo(5L);
        assertThat(result.nextRowId).isEqualTo(10L);
        assertThat(result.fileCount).isEqualTo(5L);
        assertThat(result.rowCount).isEqualTo(5L);
        assertThat(result.indexFileCount).isEqualTo(0L);

        Map<String, List<Long>> rowIdsByPartition = rowIdsByPartition(table);
        assertThat(rowIdsByPartition).hasSize(2);
        assertThat(rowIdsByPartition).containsEntry("pt=a/", Arrays.asList(5L, 6L, 7L));
        assertThat(rowIdsByPartition).containsEntry("pt=b/", Arrays.asList(8L, 9L));
        assertThat(globalIndexRanges(table)).isEmpty();

        Predicate predicate =
                new PredicateBuilder(table.rowType()).equal(table.rowType().getFieldIndex("id"), 4);
        assertThat(readPayloads(table, predicate)).containsExactly("v4");
    }

    @Test
    public void testFullReassignPreservesDataInTableWithLargeRowIdGaps() throws Exception {
        FileStoreTable table = createDataIntegrityTable();
        long scrambledNextRowId = scrambleCurrentRowIds(table);
        createBTreeIndex(table);

        Snapshot before = table.snapshotManager().latestSnapshot();
        List<String> expectedRows = readTableRows(table);
        Map<String, List<Object>> expectedFileMetadata = fileMetadataWithoutRowId(table);
        Map<String, SimpleStats> expectedValueStats = valueStatsByFile(table);
        Map<String, Long> rowCountsByPartition = rowCountsByPartition(table);
        Map<String, List<Long>> scrambledRowIds = rowIdsByPartition(table);
        int expectedFileCount = expectedFileMetadata.size();
        int expectedIndexFileCount = globalIndexRanges(table).size();

        assertThat(before.nextRowId()).isEqualTo(scrambledNextRowId);
        assertThat(before.totalRecordCount()).isEqualTo(expectedRows.size());
        assertThat(expectedFileCount)
                .isEqualTo(DATA_INTEGRITY_PARTITIONS.length * DATA_INTEGRITY_FILES_PER_PARTITION);
        assertThat(expectedIndexFileCount).isGreaterThan(0);
        assertPartitionsHaveLargeRowIdGaps(scrambledRowIds);
        assertTableDataQueryable(table, expectedRows);

        DataEvolutionRowIdReassigner.Result result =
                new DataEvolutionRowIdReassigner(table)
                        .reassign("test-full-reassign-data-integrity");

        assertThat(result.reassigned).isTrue();
        assertThat(result.previousSnapshotId).isEqualTo(before.id());
        assertThat(result.newSnapshotId).isEqualTo(before.id() + 1);
        assertThat(result.firstAssignedRowId).isEqualTo(scrambledNextRowId);
        assertThat(result.fileCount).isEqualTo(expectedFileCount);
        assertThat(result.rowCount).isEqualTo(expectedRows.size());
        assertThat(result.indexFileCount).isEqualTo(expectedIndexFileCount);

        long expectedNextRowId =
                assertContiguousRowIds(
                        expandedRowIdsByPartition(table),
                        rowCountsByPartition,
                        Arrays.asList(DATA_INTEGRITY_PARTITIONS),
                        scrambledNextRowId);
        assertThat(result.nextRowId).isEqualTo(expectedNextRowId);
        assertThat(table.snapshotManager().latestSnapshot().nextRowId())
                .isEqualTo(expectedNextRowId);
        assertThat(table.snapshotManager().latestSnapshot().totalRecordCount())
                .isEqualTo(before.totalRecordCount());
        assertThat(fileMetadataWithoutRowId(table)).isEqualTo(expectedFileMetadata);
        assertThat(valueStatsByFile(table)).isEqualTo(expectedValueStats);
        List<Range> reassignedIndexRanges = globalIndexRanges(table);
        assertThat(reassignedIndexRanges).hasSize(expectedIndexFileCount);
        for (Range range : reassignedIndexRanges) {
            assertThat(range.from).isGreaterThanOrEqualTo(scrambledNextRowId);
            assertThat(range.to).isLessThan(expectedNextRowId);
        }
        assertTableDataQueryable(table, expectedRows);
    }

    @Test
    public void testPartitionReassignPreservesDataAndOtherPartitionRowIds() throws Exception {
        FileStoreTable table = createDataIntegrityTable();
        long scrambledNextRowId = scrambleCurrentRowIds(table);
        createBTreeIndex(table);

        Snapshot before = table.snapshotManager().latestSnapshot();
        List<String> expectedRows = readTableRows(table);
        Map<String, List<Object>> expectedFileMetadata = fileMetadataWithoutRowId(table);
        Map<String, SimpleStats> expectedValueStats = valueStatsByFile(table);
        Map<String, Long> rowCountsByPartition = rowCountsByPartition(table);
        Map<String, List<Long>> beforeFirstRowIds = rowIdsByPartition(table);
        Map<String, List<Long>> beforeExpandedRowIds = expandedRowIdsByPartition(table);
        Map<String, List<Range>> beforeIndexRanges = globalIndexRangesByPartition(table);
        String reassignedPartition = "c";
        String reassignedPartitionPath = "pt=" + reassignedPartition + "/";

        assertThat(before.nextRowId()).isEqualTo(scrambledNextRowId);
        assertThat(before.totalRecordCount()).isEqualTo(expectedRows.size());
        assertPartitionsHaveLargeRowIdGaps(beforeFirstRowIds);
        assertTableDataQueryable(table, expectedRows);

        DataEvolutionRowIdReassigner.Result result =
                new DataEvolutionRowIdReassigner(
                                table, partitionPredicate(table, reassignedPartition))
                        .reassign("test-partition-reassign-data-integrity");

        long reassignedRowCount = rowCountsByPartition.get(reassignedPartitionPath);
        long expectedNextRowId = scrambledNextRowId + reassignedRowCount;
        assertThat(result.reassigned).isTrue();
        assertThat(result.previousSnapshotId).isEqualTo(before.id());
        assertThat(result.newSnapshotId).isEqualTo(before.id() + 1);
        assertThat(result.firstAssignedRowId).isEqualTo(scrambledNextRowId);
        assertThat(result.nextRowId).isEqualTo(expectedNextRowId);
        assertThat(result.fileCount).isEqualTo(DATA_INTEGRITY_FILES_PER_PARTITION);
        assertThat(result.rowCount).isEqualTo(reassignedRowCount);
        assertThat(result.indexFileCount)
                .isEqualTo(beforeIndexRanges.get(reassignedPartitionPath).size());

        Map<String, List<Long>> afterFirstRowIds = rowIdsByPartition(table);
        Map<String, List<Long>> afterExpandedRowIds = expandedRowIdsByPartition(table);
        Map<String, List<Range>> afterIndexRanges = globalIndexRangesByPartition(table);
        assertContiguousRowIds(
                afterExpandedRowIds,
                rowCountsByPartition,
                Collections.singletonList(reassignedPartition),
                scrambledNextRowId);
        assertThat(afterFirstRowIds.get(reassignedPartitionPath))
                .isNotEqualTo(beforeFirstRowIds.get(reassignedPartitionPath));
        for (String partition : DATA_INTEGRITY_PARTITIONS) {
            String partitionPath = "pt=" + partition + "/";
            if (!partition.equals(reassignedPartition)) {
                assertThat(afterFirstRowIds.get(partitionPath))
                        .isEqualTo(beforeFirstRowIds.get(partitionPath));
                assertThat(afterExpandedRowIds.get(partitionPath))
                        .isEqualTo(beforeExpandedRowIds.get(partitionPath));
                assertThat(afterIndexRanges.get(partitionPath))
                        .isEqualTo(beforeIndexRanges.get(partitionPath));
            }
        }
        assertThat(afterIndexRanges.get(reassignedPartitionPath))
                .hasSameSizeAs(beforeIndexRanges.get(reassignedPartitionPath));
        for (Range range : afterIndexRanges.get(reassignedPartitionPath)) {
            assertThat(range.from).isGreaterThanOrEqualTo(scrambledNextRowId);
            assertThat(range.to).isLessThan(expectedNextRowId);
        }

        assertThat(table.snapshotManager().latestSnapshot().nextRowId())
                .isEqualTo(expectedNextRowId);
        assertThat(table.snapshotManager().latestSnapshot().totalRecordCount())
                .isEqualTo(before.totalRecordCount());
        assertThat(fileMetadataWithoutRowId(table)).isEqualTo(expectedFileMetadata);
        assertThat(valueStatsByFile(table)).isEqualTo(expectedValueStats);
        assertTableDataQueryable(table, expectedRows);
    }

    @Test
    public void testReassignManyOutOfOrderPartitionEntries() throws Exception {
        verifyReassignOutOfOrderPartitionEntries(LARGE_ENTRY_COUNT, LARGE_MANIFEST_FILE_COUNT);
    }

    public static DataEvolutionRowIdReassigner reassignerWithBeforeCommit(
            FileStoreTable table, Runnable beforeCommit) {
        return new DataEvolutionRowIdReassigner(table, null, beforeCommit);
    }

    private FileStoreTable createTableWithInterleavedPartitions() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();
        writeOneRow(table, "a", 0);
        writeOneRow(table, "b", 1);
        writeOneRow(table, "a", 2);
        writeOneRow(table, "b", 3);
        writeOneRow(table, "a", 4);
        return table;
    }

    private FileStoreTable createTableWithPartiallyOverlappedPartitions() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();
        writeRows(table, "c", 0, 1);
        writeOneRow(table, "a", 2);
        writeOneRow(table, "b", 3);
        writeOneRow(table, "a", 4);
        return table;
    }

    private FileStoreTable createDataIntegrityTable() throws Exception {
        createTableDefault();
        FileStoreTable table = getTableDefault();
        int nextId = 0;
        for (int file = 0; file < DATA_INTEGRITY_FILES_PER_PARTITION; file++) {
            for (int partition = 0; partition < DATA_INTEGRITY_PARTITIONS.length; partition++) {
                int rowCount = 3 + (file + partition) % 5;
                int[] ids = new int[rowCount];
                for (int row = 0; row < rowCount; row++) {
                    ids[row] = nextId++;
                }
                writeRows(table, DATA_INTEGRITY_PARTITIONS[partition], ids);
            }
        }
        return table;
    }

    private long scrambleCurrentRowIds(FileStoreTable table) throws Exception {
        Snapshot latest = table.snapshotManager().latestSnapshot();
        assertThat(latest.indexManifest()).isNull();
        List<ManifestEntry> currentEntries = currentEntries(table);
        List<Long> rowIdSlots = new ArrayList<>(currentEntries.size());
        for (int i = 0; i < currentEntries.size(); i++) {
            rowIdSlots.add((i + 1L) * SCRAMBLED_ROW_ID_GAP);
        }
        Collections.shuffle(rowIdSlots, new Random(SCRAMBLED_ROW_ID_SEED));

        Map<FileEntry.Identifier, Long> assignments = new HashMap<>();
        for (int i = 0; i < currentEntries.size(); i++) {
            assignments.put(currentEntries.get(i).identifier(), rowIdSlots.get(i));
        }

        ManifestFile manifestFile = table.store().manifestFileFactory().create();
        ManifestList manifestList = table.store().manifestListFactory().create();
        List<ManifestFileMeta> rewrittenManifestMetas = new ArrayList<>();
        int rewrittenEntryCount = 0;
        for (ManifestFileMeta manifestMeta : manifestList.readDataManifests(latest)) {
            List<ManifestEntry> entries =
                    manifestFile.read(manifestMeta.fileName(), manifestMeta.fileSize());
            boolean rewritten = false;
            for (int i = 0; i < entries.size(); i++) {
                ManifestEntry entry = entries.get(i);
                Long firstRowId =
                        entry.kind() == FileKind.ADD ? assignments.get(entry.identifier()) : null;
                if (firstRowId != null) {
                    entries.set(i, entry.assignFirstRowId(firstRowId));
                    rewritten = true;
                    rewrittenEntryCount++;
                }
            }
            if (rewritten) {
                rewrittenManifestMetas.addAll(manifestFile.write(entries));
            } else {
                rewrittenManifestMetas.add(manifestMeta);
            }
        }
        assertThat(rewrittenEntryCount).isEqualTo(currentEntries.size());

        Pair<String, Long> baseManifestList = manifestList.write(rewrittenManifestMetas);
        Pair<String, Long> deltaManifestList = manifestList.write(Collections.emptyList());
        long scrambledNextRowId = (currentEntries.size() + 10L) * SCRAMBLED_ROW_ID_GAP;
        try (FileStoreCommitImpl commit =
                (FileStoreCommitImpl) table.store().newCommit("test-scramble-row-ids", table)) {
            assertThat(
                            commit.replaceManifestList(
                                    latest,
                                    latest.totalRecordCount(),
                                    baseManifestList,
                                    deltaManifestList,
                                    null,
                                    scrambledNextRowId))
                    .isTrue();
        }

        Map<FileEntry.Identifier, Long> committedAssignments = new HashMap<>();
        for (ManifestEntry entry : currentEntries(table)) {
            committedAssignments.put(entry.identifier(), entry.file().nonNullFirstRowId());
        }
        assertThat(committedAssignments).isEqualTo(assignments);
        return scrambledNextRowId;
    }

    private void verifyReassignOutOfOrderPartitionEntries(int entryCount, int manifestFileCount)
            throws Exception {
        assertThat(entryCount % 2).isEqualTo(0);
        createTableDefault();
        FileStoreTable table = getTableDefault();
        writeOneRow(table, "seed", -1);

        long oldNextRowId = writeOutOfOrderManifestSnapshot(table, entryCount, manifestFileCount);
        Snapshot before = table.snapshotManager().latestSnapshot();
        List<String> beforeManifestFiles = dataManifestFileNames(table);
        assertThat(beforeManifestFiles).hasSize(manifestFileCount);
        assertThat(before.nextRowId()).isEqualTo(oldNextRowId);
        assertThat(before.totalRecordCount()).isEqualTo(logicalRowCount(entryCount));
        ExpectedLargeManifestAssignment expectedAssignment =
                expectedLargeManifestAssignment(table, before, entryCount);

        DataEvolutionRowIdReassigner.Result result =
                new DataEvolutionRowIdReassigner(table)
                        .reassign("test-reassign-large-out-of-order-row-id");

        assertThat(result.reassigned).isTrue();
        assertThat(result.previousSnapshotId).isEqualTo(before.id());
        assertThat(result.newSnapshotId).isEqualTo(before.id() + 1);
        assertThat(result.firstAssignedRowId).isEqualTo(oldNextRowId);
        assertThat(result.nextRowId)
                .isEqualTo(oldNextRowId + expectedAssignment.reassignedRowCount);
        assertThat(result.fileCount).isEqualTo(expectedAssignment.reassignedEntryCount);
        assertThat(result.rowCount).isEqualTo(expectedAssignment.reassignedRowCount);
        assertThat(result.indexFileCount).isEqualTo(0L);

        assertReassignedOutOfOrderPartitionEntries(
                table, entryCount, oldNextRowId, expectedAssignment, beforeManifestFiles);
    }

    private long writeOutOfOrderManifestSnapshot(
            FileStoreTable table, int entryCount, int manifestFileCount) throws Exception {
        Snapshot latest = table.snapshotManager().latestSnapshot();
        ManifestFile manifestFile = table.store().manifestFileFactory().create();
        ManifestList manifestList = table.store().manifestListFactory().create();
        InternalRowSerializer partitionSerializer =
                new InternalRowSerializer(table.schema().logicalPartitionType());

        int partitionCount = largePartitionCount(entryCount);
        assertThat(entryCount).isGreaterThanOrEqualTo(manifestFileCount);
        List<ManifestFileMeta> manifestMetas = new ArrayList<>();
        Random random = new Random(RANDOM_PARTITION_SEED);
        int entryStart = 0;
        for (int manifestIndex = 0; manifestIndex < manifestFileCount; manifestIndex++) {
            int currentEntryCount =
                    entryCount / manifestFileCount
                            + (manifestIndex < entryCount % manifestFileCount ? 1 : 0);
            List<ManifestEntry> entries = new ArrayList<>(currentEntryCount);
            for (int entryOffset = 0; entryOffset < currentEntryCount; entryOffset++) {
                int entryIndex = entryStart + entryOffset;
                int partitionId = random.nextInt(partitionCount);
                entries.add(
                        largeManifestEntry(
                                partitionSerializer,
                                partitionId,
                                entryIndex,
                                logicalRowCount(entryIndex)));
            }
            manifestMetas.addAll(manifestFile.write(entries));
            entryStart += currentEntryCount;
        }
        assertThat(entryStart).isEqualTo(entryCount);
        assertThat(manifestMetas).hasSize(manifestFileCount);

        Pair<String, Long> baseManifestList = manifestList.write(manifestMetas);
        Pair<String, Long> deltaManifestList = manifestList.write(Collections.emptyList());
        long oldNextRowId = logicalRowCount(entryCount) + 1L;
        try (FileStoreCommitImpl commit =
                (FileStoreCommitImpl)
                        table.store().newCommit("test-large-out-of-order-source", table)) {
            assertThat(
                            commit.replaceManifestList(
                                    latest,
                                    logicalRowCount(entryCount),
                                    baseManifestList,
                                    deltaManifestList,
                                    latest.indexManifest(),
                                    oldNextRowId))
                    .isTrue();
        }
        return oldNextRowId;
    }

    private ManifestEntry largeManifestEntry(
            InternalRowSerializer partitionSerializer,
            int partitionId,
            int entryOrdinal,
            long firstRowId) {
        BinaryRow partition =
                partitionSerializer
                        .toBinaryRow(
                                GenericRow.of(BinaryString.fromString(largePartition(partitionId))))
                        .copy();
        long sequenceNumber = sequenceNumber(partitionId);
        DataFileMeta file =
                DataFileMeta.forAppend(
                        largeFileName(partitionId, entryOrdinal),
                        1L,
                        LARGE_ENTRY_ROW_COUNT,
                        SimpleStats.EMPTY_STATS,
                        sequenceNumber,
                        sequenceNumber,
                        0L,
                        Collections.emptyList(),
                        null,
                        FileSource.APPEND,
                        null,
                        null,
                        firstRowId,
                        null);
        return ManifestEntry.create(FileKind.ADD, partition, 0, 1, file);
    }

    private ManifestEntry planningManifestEntry(
            BinaryRow partition, String fileName, long firstRowId, long rowCount) {
        DataFileMeta file =
                DataFileMeta.forAppend(
                        fileName,
                        1L,
                        rowCount,
                        SimpleStats.EMPTY_STATS,
                        0L,
                        0L,
                        0L,
                        Collections.emptyList(),
                        null,
                        FileSource.APPEND,
                        null,
                        null,
                        firstRowId,
                        null);
        return ManifestEntry.create(FileKind.ADD, partition, 0, 1, file);
    }

    private ManifestEntry manifestEntry(
            InternalRowSerializer partitionSerializer,
            String partitionValue,
            String fileName,
            long firstRowId,
            long lastRowId) {
        BinaryRow partition =
                partitionSerializer
                        .toBinaryRow(GenericRow.of(BinaryString.fromString(partitionValue)))
                        .copy();
        return planningManifestEntry(partition, fileName, firstRowId, lastRowId - firstRowId + 1L);
    }

    private void replaceWithManifestEntries(
            FileStoreTable table, List<ManifestEntry> entries, long nextRowId) throws Exception {
        Snapshot latest = table.snapshotManager().latestSnapshot();
        ManifestFile manifestFile = table.store().manifestFileFactory().create();
        ManifestList manifestList = table.store().manifestListFactory().create();
        List<ManifestFileMeta> manifestMetas = new ArrayList<>();
        long totalRecordCount = 0L;
        for (ManifestEntry entry : entries) {
            manifestMetas.addAll(manifestFile.write(Collections.singletonList(entry)));
            totalRecordCount += entry.file().rowCount();
        }
        Pair<String, Long> baseManifestList = manifestList.write(manifestMetas);
        Pair<String, Long> deltaManifestList = manifestList.write(Collections.emptyList());
        try (FileStoreCommitImpl commit =
                (FileStoreCommitImpl)
                        table.store().newCommit("test-contiguous-run-source", table)) {
            assertThat(
                            commit.replaceManifestList(
                                    latest,
                                    totalRecordCount,
                                    baseManifestList,
                                    deltaManifestList,
                                    latest.indexManifest(),
                                    nextRowId))
                    .isTrue();
        }
    }

    private void assertReassignedOutOfOrderPartitionEntries(
            FileStoreTable table,
            int entryCount,
            long firstAssignedRowId,
            ExpectedLargeManifestAssignment expectedAssignment,
            List<String> beforeManifestFiles) {
        List<String> afterManifestFiles = dataManifestFileNames(table);
        assertThat(afterManifestFiles).hasSize(beforeManifestFiles.size());
        assertThat(afterManifestFiles)
                .doesNotContainAnyElementsOf(expectedAssignment.rewrittenManifestFiles);
        List<String> reusedManifestFiles = new ArrayList<>(beforeManifestFiles);
        reusedManifestFiles.removeAll(expectedAssignment.rewrittenManifestFiles);
        assertThat(afterManifestFiles).containsAll(reusedManifestFiles);

        List<ManifestEntry> entries =
                table.store()
                        .newScan()
                        .withSnapshot(table.snapshotManager().latestSnapshot())
                        .plan()
                        .files();
        assertThat(entries).hasSize(entryCount);

        int partitionCount = largePartitionCount(entryCount);
        int[] entriesByPartition = new int[partitionCount];
        long[] minRowIdByPartition = new long[partitionCount];
        long[] maxRowIdByPartition = new long[partitionCount];
        Arrays.fill(minRowIdByPartition, Long.MAX_VALUE);
        Arrays.fill(maxRowIdByPartition, Long.MIN_VALUE);
        List<Range> ranges = new ArrayList<>(entryCount);
        long reassignedEntryCount = 0;
        long reassignedRowCount = 0;
        for (ManifestEntry entry : entries) {
            Range range = entry.file().nonNullRowIdRange();
            ranges.add(range);
            assertThat(range.count()).isEqualTo(LARGE_ENTRY_ROW_COUNT);
            if (range.from >= firstAssignedRowId) {
                reassignedEntryCount++;
                reassignedRowCount += range.count();
            }

            int partitionId = partitionIdFromLargeFileName(entry.file().fileName());
            entriesByPartition[partitionId]++;
            minRowIdByPartition[partitionId] =
                    Math.min(minRowIdByPartition[partitionId], range.from);
            maxRowIdByPartition[partitionId] = Math.max(maxRowIdByPartition[partitionId], range.to);
            long sequenceNumber = sequenceNumber(partitionId);
            assertThat(entry.file().minSequenceNumber()).isEqualTo(sequenceNumber);
            assertThat(entry.file().maxSequenceNumber()).isEqualTo(sequenceNumber);
        }

        Collections.sort(
                ranges,
                (left, right) -> {
                    int result = Long.compare(left.from, right.from);
                    return result == 0 ? Long.compare(left.to, right.to) : result;
                });
        long previousEnd = Long.MIN_VALUE;
        for (Range range : ranges) {
            assertThat(range.from).isGreaterThan(previousEnd);
            previousEnd = range.to;
        }

        for (int partitionId = 0; partitionId < partitionCount; partitionId++) {
            assertThat(entriesByPartition[partitionId])
                    .isEqualTo(expectedAssignment.entriesByPartition[partitionId]);
            if (entriesByPartition[partitionId] == 0) {
                continue;
            }

            if (expectedAssignment.partitionsToReassign[partitionId]) {
                assertThat(minRowIdByPartition[partitionId])
                        .isGreaterThanOrEqualTo(firstAssignedRowId);
                assertThat(maxRowIdByPartition[partitionId])
                        .isEqualTo(
                                minRowIdByPartition[partitionId]
                                        + logicalRowCount(entriesByPartition[partitionId])
                                        - 1);
            } else {
                assertThat(minRowIdByPartition[partitionId])
                        .isEqualTo(expectedAssignment.minRowIdByPartition[partitionId]);
                assertThat(maxRowIdByPartition[partitionId])
                        .isEqualTo(expectedAssignment.maxRowIdByPartition[partitionId]);
            }
        }
        assertThat(reassignedEntryCount).isEqualTo(expectedAssignment.reassignedEntryCount);
        assertThat(reassignedRowCount).isEqualTo(expectedAssignment.reassignedRowCount);
        assertThat(table.snapshotManager().latestSnapshot().nextRowId())
                .isEqualTo(firstAssignedRowId + reassignedRowCount);
    }

    private long logicalRowCount(long entryCount) {
        return entryCount * LARGE_ENTRY_ROW_COUNT;
    }

    private int largePartitionCount(int entryCount) {
        return entryCount / 2;
    }

    private ExpectedLargeManifestAssignment expectedLargeManifestAssignment(
            FileStoreTable table, Snapshot snapshot, int entryCount) {
        int partitionCount = largePartitionCount(entryCount);
        int[] entriesByPartition = new int[partitionCount];
        long[] minRowIdByPartition = new long[partitionCount];
        long[] maxRowIdByPartition = new long[partitionCount];
        long logicalRowCount = logicalRowCount(entryCount);
        assertThat(logicalRowCount).isLessThanOrEqualTo((long) Integer.MAX_VALUE);
        boolean[] rowIdExists = new boolean[(int) logicalRowCount];
        Arrays.fill(minRowIdByPartition, Long.MAX_VALUE);
        Arrays.fill(maxRowIdByPartition, Long.MIN_VALUE);

        ManifestFile manifestFile = table.store().manifestFileFactory().create();
        ManifestList manifestList = table.store().manifestListFactory().create();
        List<ManifestFileMeta> manifestMetas = manifestList.readDataManifests(snapshot);
        long existingRowCount = 0;
        for (ManifestFileMeta manifestMeta : manifestMetas) {
            for (ManifestEntry entry :
                    manifestFile.read(manifestMeta.fileName(), manifestMeta.fileSize())) {
                if (entry.kind() != FileKind.ADD) {
                    continue;
                }
                Range range = entry.file().nonNullRowIdRange();
                assertThat(range.count()).isEqualTo(LARGE_ENTRY_ROW_COUNT);
                assertThat(range.from).isBetween(0L, logicalRowCount - 1);
                assertThat(range.to).isBetween(0L, logicalRowCount - 1);
                for (long rowId = range.from; rowId <= range.to; rowId++) {
                    assertThat(rowIdExists[(int) rowId]).isFalse();
                    rowIdExists[(int) rowId] = true;
                    existingRowCount++;
                }
                int partitionId = partitionIdFromLargeFileName(entry.file().fileName());
                entriesByPartition[partitionId]++;
                minRowIdByPartition[partitionId] =
                        Math.min(minRowIdByPartition[partitionId], range.from);
                maxRowIdByPartition[partitionId] =
                        Math.max(maxRowIdByPartition[partitionId], range.to);
            }
        }
        assertThat(existingRowCount).isEqualTo(logicalRowCount);

        boolean[] partitionsToReassign = new boolean[partitionCount];
        long reassignedEntryCount = 0;
        for (int partitionId = 0; partitionId < partitionCount; partitionId++) {
            int partitionEntryCount = entriesByPartition[partitionId];
            if (partitionEntryCount == 0) {
                continue;
            }
            if (maxRowIdByPartition[partitionId] - minRowIdByPartition[partitionId] + 1
                    != logicalRowCount(partitionEntryCount)) {
                partitionsToReassign[partitionId] = true;
                reassignedEntryCount += partitionEntryCount;
            }
        }

        Set<String> rewrittenManifestFiles = new HashSet<>();
        for (ManifestFileMeta manifestMeta : manifestMetas) {
            for (ManifestEntry entry :
                    manifestFile.read(manifestMeta.fileName(), manifestMeta.fileSize())) {
                if (entry.kind() != FileKind.ADD) {
                    continue;
                }
                int partitionId = partitionIdFromLargeFileName(entry.file().fileName());
                if (partitionsToReassign[partitionId]) {
                    rewrittenManifestFiles.add(manifestMeta.fileName());
                    break;
                }
            }
        }
        assertThat(reassignedEntryCount).isGreaterThan(0L);
        return new ExpectedLargeManifestAssignment(
                entriesByPartition,
                minRowIdByPartition,
                maxRowIdByPartition,
                partitionsToReassign,
                reassignedEntryCount,
                logicalRowCount(reassignedEntryCount),
                rewrittenManifestFiles);
    }

    private String largePartition(int partitionId) {
        String partition = Integer.toString(partitionId);
        StringBuilder builder = new StringBuilder("p");
        for (int i = partition.length(); i < LARGE_PARTITION_ID_WIDTH; i++) {
            builder.append('0');
        }
        return builder.append(partition).toString();
    }

    private String largeFileName(int partitionId, int entryOrdinal) {
        return LARGE_FILE_PREFIX + partitionId + "-" + entryOrdinal + LARGE_FILE_SUFFIX;
    }

    private int partitionIdFromLargeFileName(String fileName) {
        String withoutPrefixAndSuffix =
                fileName.substring(
                        LARGE_FILE_PREFIX.length(), fileName.length() - LARGE_FILE_SUFFIX.length());
        return Integer.parseInt(
                withoutPrefixAndSuffix.substring(0, withoutPrefixAndSuffix.indexOf('-')));
    }

    private long sequenceNumber(int partitionId) {
        return 10_000_000L + partitionId;
    }

    private void writeOneRow(FileStoreTable table, String partition, int id) throws Exception {
        writeRows(table, partition, id);
    }

    private void writeRows(FileStoreTable table, String partition, int... ids) throws Exception {
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = builder.newWrite();
                BatchTableCommit commit = builder.newCommit()) {
            for (int id : ids) {
                write.write(row(partition, id));
            }
            commit.commit(write.prepareCommit());
        }
    }

    private void writePartialPayload(
            FileStoreTable table, String partition, long firstRowId, String... payloads)
            throws Exception {
        RowType writeType = table.rowType().project(Arrays.asList("pt", "payload"));
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = builder.newWrite().withWriteType(writeType);
                BatchTableCommit commit = builder.newCommit()) {
            for (String payload : payloads) {
                write.write(
                        GenericRow.of(
                                BinaryString.fromString(partition),
                                BinaryString.fromString(payload)));
            }
            List<CommitMessage> messages = write.prepareCommit();
            assignFirstRowId(messages, firstRowId);
            commit.commit(messages);
        }
    }

    private FileStoreTable withManifestMergeOnNextAppend(FileStoreTable table) {
        Map<String, String> mergeOptions = new HashMap<>();
        mergeOptions.put(CoreOptions.MANIFEST_TARGET_FILE_SIZE.key(), "1GB");
        mergeOptions.put(CoreOptions.MANIFEST_MERGE_MIN_COUNT.key(), "2");
        mergeOptions.put(CoreOptions.MANIFEST_FULL_COMPACTION_FILE_SIZE.key(), "1GB");
        mergeOptions.put(CoreOptions.MANIFEST_SORT_ENABLED.key(), "false");
        return table.copy(mergeOptions);
    }

    private void assignFirstRowId(List<CommitMessage> messages, long firstRowId) {
        for (CommitMessage message : messages) {
            CommitMessageImpl commitMessage = (CommitMessageImpl) message;
            List<DataFileMeta> files =
                    new ArrayList<>(commitMessage.newFilesIncrement().newFiles());
            commitMessage.newFilesIncrement().newFiles().clear();
            for (DataFileMeta file : files) {
                commitMessage.newFilesIncrement().newFiles().add(file.assignFirstRowId(firstRowId));
            }
        }
    }

    private void writeRowsInPartitions(
            FileStoreTable table,
            String firstPartition,
            int firstId,
            String secondPartition,
            int secondId)
            throws Exception {
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = builder.newWrite();
                BatchTableCommit commit = builder.newCommit()) {
            write.write(row(firstPartition, firstId));
            write.write(row(secondPartition, secondId));
            commit.commit(write.prepareCommit());
        }
    }

    private GenericRow row(String partition, int id) {
        return GenericRow.of(
                partition == null ? null : BinaryString.fromString(partition),
                id,
                BinaryString.fromString("v" + id));
    }

    private void overwriteOneRow(FileStoreTable table, String partition, int id) throws Exception {
        BatchWriteBuilder builder = table.newBatchWriteBuilder().withOverwrite();
        try (BatchTableWrite write = builder.newWrite();
                BatchTableCommit commit = builder.newCommit()) {
            write.write(
                    GenericRow.of(
                            BinaryString.fromString(partition),
                            id,
                            BinaryString.fromString("v" + id)));
            commit.commit(write.prepareCommit());
        }
    }

    private void compactManifests(FileStoreTable table) throws Exception {
        try (BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
            commit.compactManifests();
        }
    }

    private FileEntry.Identifier compactOneFile(FileStoreTable table, String partitionPath)
            throws Exception {
        ManifestEntry compactBefore =
                currentEntries(table).stream()
                        .filter(
                                entry ->
                                        table.store()
                                                .pathFactory()
                                                .getPartitionString(entry.partition())
                                                .equals(partitionPath))
                        .findFirst()
                        .orElseThrow(
                                () ->
                                        new IllegalStateException(
                                                "Cannot find file in partition " + partitionPath));
        DataFilePathFactory pathFactory =
                table.store()
                        .pathFactory()
                        .createDataFilePathFactory(
                                compactBefore.partition(), compactBefore.bucket());
        Path compactAfterPath = pathFactory.newPath();
        table.fileIO().copyFile(pathFactory.toPath(compactBefore.file()), compactAfterPath, false);
        DataFileMeta compactAfter = compactBefore.file().rename(compactAfterPath.getName());
        CommitMessage message =
                new CommitMessageImpl(
                        compactBefore.partition(),
                        compactBefore.bucket(),
                        compactBefore.totalBuckets(),
                        DataIncrement.emptyIncrement(),
                        new CompactIncrement(
                                Collections.singletonList(compactBefore.file()),
                                Collections.singletonList(compactAfter),
                                Collections.emptyList()));
        try (BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
            commit.commit(Collections.singletonList(message));
        }
        return compactBefore.identifier();
    }

    private long assertAddDeleteEntriesConsistent(
            FileStoreTable table, FileEntry.Identifier identifier) {
        ManifestFile manifestFile = table.store().manifestFileFactory().create();
        ManifestList manifestList = table.store().manifestListFactory().create();
        Snapshot latest = table.snapshotManager().latestSnapshot();
        List<ManifestEntry> matchingEntries = new ArrayList<>();
        Set<String> matchingManifestFiles = new HashSet<>();
        for (ManifestFileMeta manifestMeta : manifestList.readDataManifests(latest)) {
            for (ManifestEntry entry :
                    manifestFile.read(manifestMeta.fileName(), manifestMeta.fileSize())) {
                if (entry.identifier().equals(identifier)) {
                    matchingEntries.add(entry);
                    matchingManifestFiles.add(manifestMeta.fileName());
                }
            }
        }

        assertThat(matchingEntries).hasSize(2);
        assertThat(matchingManifestFiles).hasSize(2);
        ManifestEntry add =
                matchingEntries.stream()
                        .filter(entry -> entry.kind() == FileKind.ADD)
                        .findFirst()
                        .orElseThrow(
                                () -> new AssertionError("Missing ADD entry for " + identifier));
        ManifestEntry delete =
                matchingEntries.stream()
                        .filter(entry -> entry.kind() == FileKind.DELETE)
                        .findFirst()
                        .orElseThrow(
                                () -> new AssertionError("Missing DELETE entry for " + identifier));
        assertThat(delete.partition()).isEqualTo(add.partition());
        assertThat(delete.bucket()).isEqualTo(add.bucket());
        assertThat(delete.totalBuckets()).isEqualTo(add.totalBuckets());
        assertThat(delete.file()).isEqualTo(add.file());
        return add.file().nonNullFirstRowId();
    }

    private void updateStatistics(FileStoreTable table) throws Exception {
        Snapshot latest = table.snapshotManager().latestSnapshot();
        Statistics statistics =
                new Statistics(
                        latest.id(),
                        latest.schemaId(),
                        latest.totalRecordCount(),
                        latest.totalRecordCount() * 100L);
        try (BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
            commit.updateStatistics(statistics);
        }
    }

    private void writeUnpartitionedRows(FileStoreTable table, int... ids) throws Exception {
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = builder.newWrite();
                BatchTableCommit commit = builder.newCommit()) {
            for (int id : ids) {
                write.write(GenericRow.of(id, BinaryString.fromString("v" + id)));
            }
            commit.commit(write.prepareCommit());
        }
    }

    private PartitionPredicate partitionPredicate(FileStoreTable table, String partition) {
        return PartitionPredicate.fromMaps(
                table.schema().logicalPartitionType(),
                Collections.singletonList(Collections.singletonMap("pt", partition)),
                table.coreOptions().partitionDefaultName());
    }

    private List<ManifestEntry> currentEntries(FileStoreTable table) {
        return table.store()
                .newScan()
                .withSnapshot(table.snapshotManager().latestSnapshot())
                .plan()
                .files();
    }

    private List<ManifestEntry> currentEntriesAtRange(
            FileStoreTable table, String partitionPath, long firstRowId, long lastRowId) {
        List<ManifestEntry> result = new ArrayList<>();
        for (ManifestEntry entry : currentEntries(table)) {
            String partition = table.store().pathFactory().getPartitionString(entry.partition());
            Range range = entry.file().nonNullRowIdRange();
            if (partitionPath.equals(partition)
                    && range.from == firstRowId
                    && range.to == lastRowId) {
                result.add(entry);
            }
        }
        return result;
    }

    private Map<String, Long> rowCountsByPartition(FileStoreTable table) {
        Map<String, Long> result = new LinkedHashMap<>();
        for (ManifestEntry entry : currentEntries(table)) {
            String partition = table.store().pathFactory().getPartitionString(entry.partition());
            result.merge(partition, entry.file().rowCount(), Long::sum);
        }
        return result;
    }

    private Map<String, List<Object>> fileMetadataWithoutRowId(FileStoreTable table) {
        Map<String, List<Object>> result = new LinkedHashMap<>();
        for (ManifestEntry entry : currentEntries(table)) {
            DataFileMeta file = entry.file();
            String partition = table.store().pathFactory().getPartitionString(entry.partition());
            String key = partition + entry.bucket() + "/" + file.fileName();
            List<Object> metadata =
                    Arrays.asList(
                            entry.kind(),
                            entry.totalBuckets(),
                            file.fileSize(),
                            file.rowCount(),
                            file.minSequenceNumber(),
                            file.maxSequenceNumber(),
                            file.schemaId(),
                            file.level(),
                            file.extraFiles(),
                            file.deleteRowCount(),
                            file.fileSource(),
                            file.valueStatsCols(),
                            file.externalPath(),
                            file.writeCols());
            assertThat(result.put(key, metadata)).isNull();
        }
        return result;
    }

    private void assertPartitionsHaveLargeRowIdGaps(
            Map<String, List<Long>> firstRowIdsByPartition) {
        assertThat(firstRowIdsByPartition).hasSize(DATA_INTEGRITY_PARTITIONS.length);
        for (String partition : DATA_INTEGRITY_PARTITIONS) {
            List<Long> firstRowIds = firstRowIdsByPartition.get("pt=" + partition + "/");
            assertThat(firstRowIds).hasSize(DATA_INTEGRITY_FILES_PER_PARTITION);
            for (int i = 1; i < firstRowIds.size(); i++) {
                assertThat(firstRowIds.get(i) - firstRowIds.get(i - 1))
                        .isGreaterThanOrEqualTo(SCRAMBLED_ROW_ID_GAP);
            }
        }
    }

    private long assertContiguousRowIds(
            Map<String, List<Long>> rowIdsByPartition,
            Map<String, Long> rowCountsByPartition,
            List<String> partitions,
            long firstRowId) {
        long nextRowId = firstRowId;
        for (String partition : partitions) {
            String partitionPath = "pt=" + partition + "/";
            long rowCount = rowCountsByPartition.get(partitionPath);
            List<Long> rowIds = rowIdsByPartition.get(partitionPath);
            assertThat(rowIds).hasSize(Math.toIntExact(rowCount));
            for (int i = 0; i < rowIds.size(); i++) {
                assertThat(rowIds.get(i)).isEqualTo(nextRowId + i);
            }
            nextRowId += rowCount;
        }
        return nextRowId;
    }

    private Map<String, List<Long>> rowIdsByPartition(FileStoreTable table) {
        Map<String, List<Long>> result = new LinkedHashMap<>();
        for (ManifestEntry entry : currentEntries(table)) {
            String partition = table.store().pathFactory().getPartitionString(entry.partition());
            result.computeIfAbsent(partition, k -> new ArrayList<>())
                    .add(entry.file().nonNullFirstRowId());
        }
        for (List<Long> rowIds : result.values()) {
            Collections.sort(rowIds);
        }
        return result;
    }

    private Map<String, SimpleStats> valueStatsByFile(FileStoreTable table) {
        Map<String, SimpleStats> result = new LinkedHashMap<>();
        for (ManifestEntry entry : currentEntries(table)) {
            SimpleStats previous = result.put(entry.file().fileName(), entry.file().valueStats());
            assertThat(previous).isNull();
        }
        return result;
    }

    private Map<String, List<Long>> expandedRowIdsByPartition(FileStoreTable table) {
        Map<String, List<Long>> result = new LinkedHashMap<>();
        for (ManifestEntry entry : currentEntries(table)) {
            String partition = table.store().pathFactory().getPartitionString(entry.partition());
            List<Long> rowIds = result.computeIfAbsent(partition, k -> new ArrayList<>());
            Range range = entry.file().nonNullRowIdRange();
            for (long rowId = range.from; rowId <= range.to; rowId++) {
                rowIds.add(rowId);
            }
        }
        for (List<Long> rowIds : result.values()) {
            Collections.sort(rowIds);
        }
        return result;
    }

    private Map<String, Set<String>> currentPartitionsByManifest(FileStoreTable table) {
        Snapshot latest = table.snapshotManager().latestSnapshot();
        ManifestFile manifestFile = table.store().manifestFileFactory().create();
        ManifestList manifestList = table.store().manifestListFactory().create();
        List<ManifestFileMeta> manifestMetas = manifestList.readDataManifests(latest);

        Set<FileEntry.Identifier> deletedIdentifiers = new HashSet<>();
        for (ManifestFileMeta manifestMeta : manifestMetas) {
            if (manifestMeta.numDeletedFiles() <= 0) {
                continue;
            }
            for (ManifestEntry entry :
                    manifestFile.read(manifestMeta.fileName(), manifestMeta.fileSize())) {
                if (entry.kind() == FileKind.DELETE) {
                    deletedIdentifiers.add(entry.identifier());
                }
            }
        }

        Map<String, Set<String>> result = new LinkedHashMap<>();
        for (ManifestFileMeta manifestMeta : manifestMetas) {
            if (manifestMeta.numAddedFiles() <= 0) {
                continue;
            }
            for (ManifestEntry entry :
                    manifestFile.read(manifestMeta.fileName(), manifestMeta.fileSize())) {
                if (entry.kind() != FileKind.ADD
                        || deletedIdentifiers.contains(entry.identifier())) {
                    continue;
                }
                String partition =
                        table.store().pathFactory().getPartitionString(entry.partition());
                result.computeIfAbsent(manifestMeta.fileName(), k -> new LinkedHashSet<>())
                        .add(partition);
            }
        }
        return result;
    }

    private List<String> dataManifestFileNames(FileStoreTable table) {
        ManifestList manifestList = table.store().manifestListFactory().create();
        Snapshot latest = table.snapshotManager().latestSnapshot();
        List<String> result = new ArrayList<>();
        for (ManifestFileMeta manifestMeta : manifestList.readDataManifests(latest)) {
            result.add(manifestMeta.fileName());
        }
        return result;
    }

    private void createBTreeIndex(FileStoreTable table) throws Exception {
        SortedGlobalIndexScanner builder =
                new SortedGlobalIndexScanner(table, "btree")
                        .withIndexFields(Collections.singletonList("id"));
        ScanResult<DataSplit> scanResult =
                builder.scan()
                        .orElseThrow(
                                () ->
                                        new IllegalStateException(
                                                "Expected scan result when building index."));
        List<CommitMessage> commitMessages = new ArrayList<>();
        for (DataSplit dataSplit :
                GlobalIndexBuilderUtils.splitByContiguousRowRange(scanResult.entries())) {
            commitMessages.addAll(
                    SortedGlobalIndexTestUtils.buildIndex(
                            table, "btree", "id", dataSplit, scanResult.scanSnapshotId()));
        }
        try (BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
            commit.commit(commitMessages);
        }
    }

    private void setGlobalIndexSourceMeta(FileStoreTable table, long scanSnapshotId)
            throws Exception {
        Snapshot latest = table.snapshotManager().latestSnapshot();
        IndexManifestFile indexManifestFile = table.store().indexManifestFileFactory().create();
        byte[] sourceMeta = new DataEvolutionIndexSourceMeta(scanSnapshotId).serialize();
        List<IndexManifestEntry> rewritten = new ArrayList<>();
        for (IndexManifestEntry entry : indexManifestFile.read(latest.indexManifest())) {
            IndexFileMeta indexFile = entry.indexFile();
            GlobalIndexMeta globalIndex = indexFile.globalIndexMeta();
            assertThat(globalIndex).isNotNull();
            rewritten.add(
                    new IndexManifestEntry(
                            entry.kind(),
                            entry.partition(),
                            entry.bucket(),
                            new IndexFileMeta(
                                    indexFile.indexType(),
                                    indexFile.fileName(),
                                    indexFile.fileSize(),
                                    indexFile.rowCount(),
                                    indexFile.dvRanges(),
                                    indexFile.externalPath(),
                                    new GlobalIndexMeta(
                                            globalIndex.rowRangeStart(),
                                            globalIndex.rowRangeEnd(),
                                            globalIndex.indexFieldId(),
                                            globalIndex.extraFieldIds(),
                                            globalIndex.indexMeta(),
                                            sourceMeta))));
        }
        replaceLatestSnapshotIndexManifest(
                table, latest, indexManifestFile.writeWithoutRolling(rewritten));
    }

    private void replaceGlobalIndexRangesWithPartitionSpanningRanges(FileStoreTable table)
            throws Exception {
        Snapshot latest = table.snapshotManager().latestSnapshot();
        IndexManifestFile indexManifestFile = table.store().indexManifestFileFactory().create();
        List<IndexManifestEntry> rewritten = new ArrayList<>();
        for (IndexManifestEntry entry : indexManifestFile.read(latest.indexManifest())) {
            GlobalIndexMeta globalIndex = entry.indexFile().globalIndexMeta();
            assertThat(globalIndex).isNotNull();

            Range staleRowRange;
            String partition = table.store().pathFactory().getPartitionString(entry.partition());
            if (partition.equals("pt=a/")) {
                staleRowRange = new Range(0, 4);
            } else if (partition.equals("pt=b/")) {
                staleRowRange = new Range(1, 3);
            } else {
                throw new IllegalStateException("Unexpected partition " + partition);
            }

            GlobalIndexMeta staleGlobalIndex =
                    new GlobalIndexMeta(
                            staleRowRange.from,
                            staleRowRange.to,
                            globalIndex.indexFieldId(),
                            globalIndex.extraFieldIds(),
                            globalIndex.indexMeta());
            IndexFileMeta indexFile = entry.indexFile();
            rewritten.add(
                    new IndexManifestEntry(
                            entry.kind(),
                            entry.partition(),
                            entry.bucket(),
                            new IndexFileMeta(
                                    indexFile.indexType(),
                                    indexFile.fileName(),
                                    indexFile.fileSize(),
                                    indexFile.rowCount(),
                                    indexFile.dvRanges(),
                                    indexFile.externalPath(),
                                    staleGlobalIndex)));
        }

        String staleIndexManifest = indexManifestFile.writeWithoutRolling(rewritten);
        replaceLatestSnapshotIndexManifest(table, latest, staleIndexManifest);
    }

    private void appendGlobalIndexRange(FileStoreTable table, String partition, Range rowRange)
            throws Exception {
        Snapshot latest = table.snapshotManager().latestSnapshot();
        IndexManifestFile indexManifestFile = table.store().indexManifestFileFactory().create();
        List<IndexManifestEntry> entries = indexManifestFile.read(latest.indexManifest());
        IndexManifestEntry template = null;
        for (IndexManifestEntry entry : entries) {
            if (table.store()
                    .pathFactory()
                    .getPartitionString(entry.partition())
                    .equals(partition)) {
                template = entry;
                break;
            }
        }
        assertThat(template).isNotNull();
        IndexFileMeta indexFile = template.indexFile();
        GlobalIndexMeta globalIndex = indexFile.globalIndexMeta();
        assertThat(globalIndex).isNotNull();
        entries.add(
                new IndexManifestEntry(
                        template.kind(),
                        template.partition(),
                        template.bucket(),
                        new IndexFileMeta(
                                indexFile.indexType(),
                                indexFile.fileName(),
                                indexFile.fileSize(),
                                indexFile.rowCount(),
                                indexFile.dvRanges(),
                                indexFile.externalPath(),
                                new GlobalIndexMeta(
                                        rowRange.from,
                                        rowRange.to,
                                        globalIndex.indexFieldId(),
                                        globalIndex.extraFieldIds(),
                                        globalIndex.indexMeta()))));
        replaceLatestSnapshotIndexManifest(
                table, latest, indexManifestFile.writeWithoutRolling(entries));
    }

    private void replaceLatestSnapshotIndexManifest(
            FileStoreTable table, Snapshot latest, String indexManifest) throws Exception {
        Snapshot staleSnapshot =
                new Snapshot(
                        latest.version(),
                        UUID.randomUUID().toString(),
                        latest.id(),
                        latest.schemaId(),
                        latest.baseManifestList(),
                        latest.baseManifestListSize(),
                        latest.deltaManifestList(),
                        latest.deltaManifestListSize(),
                        latest.changelogManifestList(),
                        latest.changelogManifestListSize(),
                        indexManifest,
                        latest.commitUser(),
                        latest.writerVersion(),
                        latest.commitIdentifier(),
                        latest.commitKind(),
                        latest.timeMillis(),
                        latest.totalRecordCount(),
                        latest.deltaRecordCount(),
                        latest.changelogRecordCount(),
                        latest.watermark(),
                        latest.statistics(),
                        latest.properties(),
                        latest.nextRowId(),
                        latest.operation(),
                        latest.refreshState());
        SnapshotManager snapshotManager = table.snapshotManager();
        snapshotManager
                .fileIO()
                .overwriteFileUtf8(
                        snapshotManager.snapshotPath(latest.id()), staleSnapshot.toJson());
        snapshotManager.invalidateCache();
    }

    private List<Range> globalIndexRanges(FileStoreTable table) {
        List<Range> ranges = new ArrayList<>();
        List<IndexManifestEntry> entries =
                table.store()
                        .indexManifestFileFactory()
                        .create()
                        .read(table.snapshotManager().latestSnapshot().indexManifest());
        for (IndexManifestEntry entry : entries) {
            GlobalIndexMeta globalIndex = entry.indexFile().globalIndexMeta();
            if (globalIndex != null) {
                ranges.add(globalIndex.rowRange());
            }
        }
        Collections.sort(
                ranges,
                (left, right) -> {
                    int result = Long.compare(left.from, right.from);
                    return result == 0 ? Long.compare(left.to, right.to) : result;
                });
        return ranges;
    }

    private Map<String, List<Range>> globalIndexRangesByPartition(FileStoreTable table) {
        Map<String, List<Range>> result = new LinkedHashMap<>();
        List<IndexManifestEntry> entries =
                table.store()
                        .indexManifestFileFactory()
                        .create()
                        .read(table.snapshotManager().latestSnapshot().indexManifest());
        for (IndexManifestEntry entry : entries) {
            GlobalIndexMeta globalIndex = entry.indexFile().globalIndexMeta();
            if (globalIndex == null) {
                continue;
            }
            String partition = table.store().pathFactory().getPartitionString(entry.partition());
            result.computeIfAbsent(partition, ignored -> new ArrayList<>())
                    .add(globalIndex.rowRange());
        }
        for (List<Range> ranges : result.values()) {
            Collections.sort(
                    ranges,
                    (left, right) -> {
                        int compare = Long.compare(left.from, right.from);
                        return compare == 0 ? Long.compare(left.to, right.to) : compare;
                    });
        }
        return result;
    }

    private void assertTableDataQueryable(FileStoreTable table, List<String> expectedRows)
            throws Exception {
        assertThat(readTableRows(table)).containsExactlyElementsOf(expectedRows);

        PredicateBuilder predicateBuilder = new PredicateBuilder(table.rowType());
        int partitionField = table.rowType().getFieldIndex("pt");
        for (String partition : DATA_INTEGRITY_PARTITIONS) {
            Predicate predicate =
                    predicateBuilder.equal(partitionField, BinaryString.fromString(partition));
            assertThat(readTableRows(table, predicate))
                    .containsExactlyElementsOf(rowsForPartition(expectedRows, partition));
        }

        int idField = table.rowType().getFieldIndex("id");
        int[] pointIds = {0, expectedRows.size() / 2, expectedRows.size() - 1};
        for (int id : pointIds) {
            Predicate predicate = predicateBuilder.equal(idField, id);
            assertThat(readTableRows(table, predicate)).containsAll(rowsForId(expectedRows, id));
        }
    }

    private List<String> rowsForPartition(List<String> rows, String partition) {
        List<String> result = new ArrayList<>();
        for (String row : rows) {
            if (row.split("\\|", 3)[1].equals(partition)) {
                result.add(row);
            }
        }
        return result;
    }

    private List<String> rowsForId(List<String> rows, int id) {
        List<String> result = new ArrayList<>();
        String prefix = id + "|";
        for (String row : rows) {
            if (row.startsWith(prefix)) {
                result.add(row);
            }
        }
        return result;
    }

    private List<String> readTableRows(FileStoreTable table) throws Exception {
        return readTableRows(table.newReadBuilder());
    }

    private List<String> readTableRows(FileStoreTable table, Predicate predicate) throws Exception {
        return readTableRows(table.newReadBuilder().withFilter(predicate));
    }

    private List<String> readTableRows(ReadBuilder readBuilder) throws Exception {
        List<String> result = new ArrayList<>();
        readBuilder
                .newRead()
                .createReader(readBuilder.newScan().plan())
                .forEachRemaining(
                        row -> {
                            InternalRow projected = row;
                            String partition = projected.getString(0).toString();
                            int id = projected.getInt(1);
                            String payload = projected.getString(2).toString();
                            result.add(id + "|" + partition + "|" + payload);
                        });
        Collections.sort(result);
        return result;
    }

    private List<String> readPayloads(FileStoreTable table, Predicate predicate) throws Exception {
        ReadBuilder readBuilder = table.newReadBuilder().withFilter(predicate);
        List<String> result = new ArrayList<>();
        readBuilder
                .newRead()
                .createReader(readBuilder.newScan().plan())
                .forEachRemaining(
                        row -> {
                            InternalRow projected = row;
                            result.add(projected.getString(2).toString());
                        });
        return result;
    }

    private static class ExpectedLargeManifestAssignment {

        private final int[] entriesByPartition;
        private final long[] minRowIdByPartition;
        private final long[] maxRowIdByPartition;
        private final boolean[] partitionsToReassign;
        private final long reassignedEntryCount;
        private final long reassignedRowCount;
        private final Set<String> rewrittenManifestFiles;

        private ExpectedLargeManifestAssignment(
                int[] entriesByPartition,
                long[] minRowIdByPartition,
                long[] maxRowIdByPartition,
                boolean[] partitionsToReassign,
                long reassignedEntryCount,
                long reassignedRowCount,
                Set<String> rewrittenManifestFiles) {
            this.entriesByPartition = entriesByPartition;
            this.minRowIdByPartition = minRowIdByPartition;
            this.maxRowIdByPartition = maxRowIdByPartition;
            this.partitionsToReassign = partitionsToReassign;
            this.reassignedEntryCount = reassignedEntryCount;
            this.reassignedRowCount = reassignedRowCount;
            this.rewrittenManifestFiles = rewrittenManifestFiles;
        }
    }
}
