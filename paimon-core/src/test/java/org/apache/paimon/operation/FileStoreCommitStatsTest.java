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

package org.apache.paimon.operation;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.KeyValue;
import org.apache.paimon.Snapshot;
import org.apache.paimon.TestFileStore;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.manifest.ManifestCommittable;
import org.apache.paimon.partition.PartitionPredicate;
import org.apache.paimon.schema.FileSystemSchemaManager;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.stats.ColStats;
import org.apache.paimon.stats.Statistics;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowKind;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for inheriting {@link Statistics} across metadata-only schema changes. */
public class FileStoreCommitStatsTest extends FileStoreCommitTestBase {

    static Stream<Arguments> operations() {
        List<Arguments> arguments = new ArrayList<>();
        for (String op :
                Arrays.asList(
                        "append",
                        "empty-commit",
                        "truncate",
                        "truncate-partition",
                        "overwrite",
                        "pk-delete",
                        "full-compaction",
                        "compact-manifest",
                        "expire",
                        "late-analyze",
                        "empty-table-analyze")) {
            for (String alter : Arrays.asList("none", "before", "after")) {
                arguments.add(Arguments.of(op, alter));
            }
        }
        return arguments.stream();
    }

    /**
     * Differential guard: a metadata-only ALTER, placed before or after the operation, must not
     * change statistics inheritance. Without the ALTER, stats under the same schema are inherited
     * by every commit regardless of data changes, so the expected result is pinned to that baseline
     * for every run.
     */
    @ParameterizedTest(name = "{0}, metadata-only alter = {1}")
    @MethodSource("operations")
    public void testMetadataOnlyAlterKeepsSameSchemaInheritance(String op, String alter)
            throws Exception {
        TestFileStore store = createStore(false, 1, CoreOptions.ChangelogProducer.NONE);
        // Override the randomized manifest size so that compactManifest() merges manifests
        store.options().toConfiguration().set(CoreOptions.MANIFEST_TARGET_FILE_SIZE.key(), "8 mb");
        FileSystemSchemaManager schemaManager =
                new FileSystemSchemaManager(new LocalFileIO(), new Path(tempDir.toUri()));
        List<KeyValue> rows = generateDataList(10);
        KeyValue first = rows.get(0);
        BinaryRow partition = gen.getPartition(first);
        store.commitData(rows, gen::getPartition, kv -> 0);
        Statistics expected = analyze(store, 10L, defaultColStats());

        if (alter.equals("before")) {
            alterMetadataOnly(schemaManager);
        }

        switch (op) {
            case "append":
                store.commitData(generateDataList(1), gen::getPartition, kv -> 0);
                break;
            case "empty-commit":
                commitEmpty(store, 100L);
                break;
            case "truncate":
                truncateTable(store);
                break;
            case "truncate-partition":
                truncatePartition(store, partition);
                break;
            case "overwrite":
                store.overwriteData(
                        generateDataList(1), gen::getPartition, kv -> 0, Collections.emptyMap());
                break;
            case "pk-delete":
                KeyValue delete =
                        new KeyValue()
                                .replace(
                                        first.key(),
                                        first.sequenceNumber(),
                                        RowKind.DELETE,
                                        first.value());
                store.commitData(Collections.singletonList(delete), kv -> partition, kv -> 0);
                break;
            case "full-compaction":
                fullCompact(store, partition, 100L);
                break;
            case "compact-manifest":
                // two manifests so that compaction actually produces a new snapshot
                store.commitData(generateDataList(1), gen::getPartition, kv -> 0);
                long beforeCompact = store.snapshotManager().latestSnapshotId();
                try (FileStoreCommitImpl commit = store.newCommit()) {
                    commit.compactManifest();
                }
                assertThat(store.snapshotManager().latestSnapshotId()).isGreaterThan(beforeCompact);
                break;
            case "expire":
                commitEmpty(store, 100L);
                commitEmpty(store, 101L);
                store.newExpire(1, 1, 0L).expire();
                break;
            case "late-analyze":
                // ANALYZE stamped before the truncation publishes different stats afterwards
                Snapshot beforeTruncate = store.snapshotManager().latestSnapshot();
                expected =
                        new Statistics(
                                beforeTruncate.id(),
                                beforeTruncate.schemaId(),
                                7L,
                                700L,
                                defaultColStats());
                truncateTable(store);
                try (FileStoreCommitImpl commit = store.newCommit()) {
                    commit.commitStatistics(expected, Long.MAX_VALUE);
                }
                break;
            case "empty-table-analyze":
                truncateTable(store);
                expected =
                        analyze(
                                store,
                                0L,
                                Collections.singletonMap(
                                        "orderId",
                                        ColStats.newColStats(3, 0L, null, null, 0L, 8L, 8L)));
                break;
            default:
                throw new IllegalArgumentException(op);
        }

        if (alter.equals("after")) {
            alterMetadataOnly(schemaManager);
        }

        store.commitData(generateDataList(1), gen::getPartition, kv -> 0);
        assertThat(store.newStatsFileHandler().readStats()).contains(expected);
    }

    @Test
    public void testPreserveAndInvalidateAcrossSchemaChanges() throws Exception {
        TestFileStore store = createStore(false, 2, CoreOptions.ChangelogProducer.NONE);
        FileSystemSchemaManager schemaManager =
                new FileSystemSchemaManager(new LocalFileIO(), new Path(tempDir.toUri()));
        store.commitData(generateDataList(10), gen::getPartition, kv -> 0);
        analyze(store, 10L, defaultColStats());
        String statsFile = store.snapshotManager().latestSnapshot().statistics();

        // Option changes (any option) and table comments preserve stats across schema IDs
        schemaManager.commitChanges(
                SchemaChange.setOption(CoreOptions.SNAPSHOT_NUM_RETAINED_MIN.key(), "20"),
                SchemaChange.setOption(CoreOptions.IGNORE_DELETE.key(), "true"));
        schemaManager.commitChanges(
                SchemaChange.removeOption(CoreOptions.SNAPSHOT_NUM_RETAINED_MIN.key()),
                SchemaChange.setOption(CoreOptions.SCAN_BUCKET.key(), "0"),
                SchemaChange.updateComment("table comment"));
        for (int i = 1; i <= 3; i++) {
            TableSchema updated =
                    schemaManager.commitChanges(SchemaChange.updateComment("comment-" + i));
            assertThat(updated.statsCompatibleFromSchemaId()).isEqualTo(0L);
        }
        store.commitData(generateDataList(10), gen::getPartition, kv -> 0);
        Snapshot base = store.snapshotManager().latestSnapshot();
        assertThat(base.statistics()).isEqualTo(statsFile);

        // An intervening structural change (rename a column and rename it back) drops stats
        // stamped with a schema before it, even though the final structure is identical
        schemaManager.commitChanges(SchemaChange.renameColumn("itemId", "itemIdRenamed"));
        TableSchema renamedBack =
                schemaManager.commitChanges(SchemaChange.renameColumn("itemIdRenamed", "itemId"));
        assertThat(renamedBack.fields()).isEqualTo(schemaManager.schema(base.schemaId()).fields());
        // A later table comment change carries the reset boundary forward, not an older one
        TableSchema commented =
                schemaManager.commitChanges(SchemaChange.updateComment("after rename back"));
        assertThat(commented.statsCompatibleFromSchemaId()).isEqualTo(renamedBack.id());
        try (FileStoreCommitImpl commit = store.newCommit()) {
            commit.commitStatistics(
                    new Statistics(base.id(), base.schemaId(), 6L, 600L, defaultColStats()),
                    Long.MAX_VALUE);
        }
        assertStatsDroppedOnNextWrite(store);

        // A column comment is part of the field, so changing it drops stats
        analyze(store, 10L, defaultColStats());
        schemaManager.commitChanges(SchemaChange.updateColumnComment("itemId", "item id"));
        assertStatsDroppedOnNextWrite(store);

        // REPLACE TABLE with an identical schema resets the boundary
        analyze(store, 10L, defaultColStats());
        TableSchema current = schemaManager.latest().get();
        TableSchema replaced = TableSchema.create(current.id() + 1, current.toSchema());
        assertThat(replaced.statsCompatibleFromSchemaId()).isEqualTo(replaced.id());
        assertThat(schemaManager.commit(replaced)).isTrue();
        assertStatsDroppedOnNextWrite(store);

        // Allocating a field ID (adding and dropping a temporary column) is a structural change
        analyze(store, 10L, defaultColStats());
        schemaManager.commitChanges(
                SchemaChange.addColumn("temporary", DataTypes.INT()),
                SchemaChange.dropColumn("temporary"));
        assertStatsDroppedOnNextWrite(store);

        // Structural changes drop stats
        analyze(store, 10L, defaultColStats());
        schemaManager.commitChanges(SchemaChange.addColumn("extra", DataTypes.INT()));
        assertStatsDroppedOnNextWrite(store);
    }

    private static void alterMetadataOnly(FileSystemSchemaManager schemaManager) throws Exception {
        schemaManager.commitChanges(
                SchemaChange.updateComment("metadata-only change"),
                SchemaChange.setOption(CoreOptions.SNAPSHOT_NUM_RETAINED_MIN.key(), "20"));
    }

    private void assertStatsDroppedOnNextWrite(TestFileStore store) throws Exception {
        store.commitData(generateDataList(1), gen::getPartition, kv -> 0);
        assertThat(store.snapshotManager().latestSnapshot().statistics()).isNull();
    }

    private static Statistics analyze(
            TestFileStore store, long rowCount, Map<String, ColStats<?>> colStats)
            throws Exception {
        Snapshot latest = store.snapshotManager().latestSnapshot();
        Statistics stats =
                new Statistics(latest.id(), latest.schemaId(), rowCount, rowCount * 100, colStats);
        try (FileStoreCommitImpl commit = store.newCommit()) {
            commit.commitStatistics(stats, Long.MAX_VALUE);
        }
        return stats;
    }

    private static Map<String, ColStats<?>> defaultColStats() {
        return Collections.singletonMap(
                "orderId", ColStats.newColStats(3, 10L, 1L, 10L, 0L, 8L, 8L));
    }

    private static void truncateTable(TestFileStore store) throws Exception {
        try (FileStoreCommitImpl commit = store.newCommit()) {
            commit.withOperation(Snapshot.Operation.TRUNCATE);
            commit.truncateTable(Long.MAX_VALUE);
        }
    }

    private static void truncatePartition(TestFileStore store, BinaryRow partition)
            throws Exception {
        try (FileStoreCommitImpl commit = store.newCommit()) {
            commit.withOperation(Snapshot.Operation.TRUNCATE);
            commit.dropPartitions(
                    PartitionPredicate.fromMultiple(
                            store.partitionType(), Collections.singletonList(partition)),
                    Long.MAX_VALUE);
        }
    }

    private static void fullCompact(TestFileStore store, BinaryRow partition, long identifier)
            throws Exception {
        AbstractFileStoreWrite<KeyValue> write = store.newWrite();
        try (FileStoreCommitImpl commit = store.newCommit()) {
            write.compact(partition, 0, true);
            commit.commit(
                    new ManifestCommittable(
                            identifier, null, write.prepareCommit(true, identifier)),
                    false);
        } finally {
            write.close();
        }
    }

    private static void commitEmpty(TestFileStore store, long identifier) throws Exception {
        try (FileStoreCommitImpl commit = store.newCommit()) {
            commit.ignoreEmptyCommit(false);
            commit.commit(new ManifestCommittable(identifier), false);
        }
    }
}
