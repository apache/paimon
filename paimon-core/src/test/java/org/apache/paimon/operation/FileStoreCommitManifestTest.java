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
import org.apache.paimon.RefreshState;
import org.apache.paimon.Snapshot;
import org.apache.paimon.TestFileStore;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.manifest.FileEntry;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.manifest.ManifestCommittable;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.manifest.ManifestFile;
import org.apache.paimon.manifest.ManifestFileMeta;
import org.apache.paimon.options.Options;
import org.apache.paimon.utils.JsonSerdeUtil;
import org.apache.paimon.utils.Pair;

import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.databind.node.ObjectNode;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.apache.paimon.stats.SimpleStats.EMPTY_STATS;
import static org.apache.paimon.utils.Preconditions.checkNotNull;
import static org.assertj.core.api.Assertions.assertThat;

/** Tests for committing and maintaining manifest lists. */
public class FileStoreCommitManifestTest extends FileStoreCommitTestBase {

    @ParameterizedTest
    @CsvSource({
        "false,false,default",
        "false,true,default",
        "true,false,default",
        "true,true,default",
        "false,false,true",
        "false,true,true",
        "true,false,true",
        "true,true,true",
        "false,false,false",
        "false,true,false",
        "true,false,false",
        "true,true,false"
    })
    public void testCommitManifestMerge(
            boolean sortEnabled, boolean writeOnly, String skipOnWriteOnly) throws Exception {
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.MANIFEST_MERGE_MIN_COUNT.key(), "2");
        options.put(CoreOptions.MANIFEST_SORT_ENABLED.key(), String.valueOf(sortEnabled));
        options.put(CoreOptions.WRITE_ONLY.key(), String.valueOf(writeOnly));
        if (!"default".equals(skipOnWriteOnly)) {
            options.put(CoreOptions.MANIFEST_MERGE_SKIP_ON_WRITE_ONLY.key(), skipOnWriteOnly);
        }
        TestFileStore store = createStore(false, options);
        // Override the randomized manifest size in TestFileStore to keep both files under budget.
        store.options().toConfiguration().set(CoreOptions.MANIFEST_TARGET_FILE_SIZE.key(), "8 mb");
        List<KeyValue> expected = new ArrayList<>();
        List<ManifestFileMeta> previousManifests = Collections.emptyList();
        for (int i = 0; i < 3; i++) {
            KeyValue kv = gen.nextInsert("20211110", 8, (long) i, null, "value-" + i);
            expected.add(kv);
            Snapshot snapshot =
                    store.commitData(Collections.singletonList(kv), gen::getPartition, value -> 0)
                            .get(0);
            if (i == 1) {
                previousManifests =
                        store.manifestListFactory().create().readDataManifests(snapshot);
            }
        }

        Snapshot latest = store.snapshotManager().latestSnapshot();
        List<ManifestFileMeta> baseManifests =
                store.manifestListFactory()
                        .create()
                        .read(latest.baseManifestList(), latest.baseManifestListSize());
        if (writeOnly && "true".equals(skipOnWriteOnly)) {
            assertThat(baseManifests).hasSize(2).containsExactlyElementsOf(previousManifests);
        } else {
            assertThat(baseManifests).hasSize(1);
            assertThat(baseManifests.get(0).numAddedFiles()).isEqualTo(2);
        }
        assertThat(store.toKvMap(store.readKvsFromSnapshot(latest.id())))
                .isEqualTo(store.toKvMap(expected));
    }

    @ParameterizedTest
    @CsvSource({
        "true,false,false",
        "false,false,false",
        "true,true,false",
        "false,true,false",
        "true,false,true",
        "false,false,true",
        "true,true,true",
        "false,true,true"
    })
    public void testManifestCompact(
            boolean skipOnWriteOnly, boolean writeOnly, boolean engineMerger) throws Exception {
        Map<String, String> options = new HashMap<>();
        options.put(
                CoreOptions.MANIFEST_MERGE_SKIP_ON_WRITE_ONLY.key(),
                String.valueOf(skipOnWriteOnly));
        options.put(CoreOptions.WRITE_ONLY.key(), String.valueOf(writeOnly));
        TestFileStore store = createStore(false, options);

        List<KeyValue> keyValues = generateDataList(1);
        BinaryRow partition = gen.getPartition(keyValues.get(0));
        // commit 1
        Snapshot snapshot1 = store.commitData(keyValues, s -> partition, kv -> 0).get(0);
        // commit 2
        Snapshot snapshot2 =
                store.overwriteData(keyValues, s -> partition, kv -> 0, Collections.emptyMap())
                        .get(0);
        // commit 3
        RefreshState refreshState = new RefreshState(Collections.singletonMap("events@main", 7L));
        Snapshot snapshot3 =
                store.commitDataImpl(
                                keyValues,
                                kv -> partition,
                                kv -> 0,
                                true,
                                null,
                                null,
                                Collections.emptyList(),
                                (commit, committable) ->
                                        commit.overwritePartition(
                                                Collections.emptyMap(), committable, refreshState))
                        .get(0);
        assertThat(snapshot3.refreshState()).isEqualTo(refreshState);

        long deleteNum =
                store.manifestListFactory().create().readDataManifests(snapshot3).stream()
                        .mapToLong(ManifestFileMeta::numDeletedFiles)
                        .sum();
        assertThat(deleteNum).isGreaterThan(0);
        try (FileStoreCommitImpl commit = store.newCommit()) {
            if (engineMerger) {
                ManifestFile manifest = store.manifestFileFactory().create();
                commit.compactManifest(
                        inputs -> {
                            List<ManifestEntry> entries =
                                    inputs.stream()
                                            .flatMap(
                                                    meta -> manifest.read(meta.fileName()).stream())
                                            .collect(Collectors.toList());
                            return manifest.write(new ArrayList<>(FileEntry.mergeEntries(entries)));
                        });
            } else {
                commit.compactManifest();
            }
        }
        Snapshot latest = store.snapshotManager().latestSnapshot();
        assertThat(latest.id()).isEqualTo(snapshot3.id() + 1);
        assertThat(latest.refreshState()).isEqualTo(refreshState);
        assertThat(store.toKvMap(store.readKvsFromSnapshot(latest.id())))
                .isEqualTo(store.toKvMap(keyValues));
        assertThat(
                        store.manifestListFactory().create().readDataManifests(latest).stream()
                                .mapToLong(ManifestFileMeta::numDeletedFiles)
                                .sum())
                .isEqualTo(0);
    }

    @Test
    public void testManifestSortCompactManifestUsesFullCompactionThresholds() {
        Options options = new Options();
        options.set(CoreOptions.MANIFEST_SORT_ENABLED, true);
        options.set(CoreOptions.MANIFEST_MERGE_MIN_COUNT, 100);
        options.set(CoreOptions.MANIFEST_FULL_COMPACTION_FILE_SIZE.key(), Long.MAX_VALUE + "B");

        CoreOptions compactOptions =
                FileStoreCommitImpl.manifestCompactionOptions(new CoreOptions(options));

        assertThat(compactOptions.manifestMergeMinCount()).isEqualTo(1);
        assertThat(compactOptions.manifestFullCompactionThresholdSize().getBytes()).isEqualTo(1);
    }

    @Test
    public void testDropStatsForOverwrite() throws Exception {
        TestFileStore store = createStore(false);
        store.options().toConfiguration().set(CoreOptions.MANIFEST_DELETE_FILE_DROP_STATS, true);

        List<KeyValue> keyValues = generateDataList(1);
        BinaryRow partition = gen.getPartition(keyValues.get(0));
        // commit 1
        Snapshot snapshot1 = store.commitData(keyValues, s -> partition, kv -> 0).get(0);
        // overwrite commit 2
        Snapshot snapshot2 =
                store.overwriteData(keyValues, s -> partition, kv -> 0, Collections.emptyMap())
                        .get(0);
        ManifestFile manifestFile = store.manifestFileFactory().create();
        List<ManifestEntry> entries =
                store.manifestListFactory().create().readDataManifests(snapshot2).stream()
                        .flatMap(meta -> manifestFile.read(meta.fileName()).stream())
                        .collect(Collectors.toList());
        for (ManifestEntry manifestEntry : entries) {
            if (manifestEntry.kind() == FileKind.DELETE) {
                assertThat(manifestEntry.file().valueStats()).isEqualTo(EMPTY_STATS);
            }
        }
    }

    @Test
    public void testManifestCompactFull() throws Exception {
        // Disable full compaction by options.
        TestFileStore store =
                createStore(
                        false,
                        Collections.singletonMap(
                                CoreOptions.MANIFEST_FULL_COMPACTION_FILE_SIZE.key(),
                                String.valueOf(Long.MAX_VALUE)));

        List<KeyValue> keyValues = generateDataList(1);
        BinaryRow partition = gen.getPartition(keyValues.get(0));
        // commit 1
        Snapshot snapshot = store.commitData(keyValues, s -> partition, kv -> 0).get(0);

        for (int i = 0; i < 100; i++) {
            snapshot =
                    store.overwriteData(keyValues, s -> partition, kv -> 0, Collections.emptyMap())
                            .get(0);
        }

        long deleteNum =
                store.manifestListFactory().create().readDataManifests(snapshot).stream()
                        .mapToLong(ManifestFileMeta::numDeletedFiles)
                        .sum();
        assertThat(deleteNum).isGreaterThan(0);
        store.newCommit().compactManifest();
        Snapshot latest = store.snapshotManager().latestSnapshot();
        assertThat(
                        store.manifestListFactory().create().readDataManifests(latest).stream()
                                .mapToLong(ManifestFileMeta::numDeletedFiles)
                                .sum())
                .isEqualTo(0);
    }

    @Test
    public void testCommitManifestWithProperties() throws Exception {
        TestFileStore store = createStore(false);

        try (FileStoreCommit fileStoreCommit = store.newCommit()) {
            fileStoreCommit.ignoreEmptyCommit(false);

            // commit with empty properties, the properties in snapshot should be null
            ManifestCommittable manifestCommittable = new ManifestCommittable(0);
            fileStoreCommit.commit(manifestCommittable, false);
            Snapshot snapshot = checkNotNull(store.snapshotManager().latestSnapshot());
            assertThat(snapshot.properties()).isNull();

            // commit with non-empty properties
            manifestCommittable = new ManifestCommittable(0);
            manifestCommittable.addProperty("k1", "v1");
            manifestCommittable.addProperty("k2", "v2");
            fileStoreCommit.commit(manifestCommittable, false);
            snapshot = checkNotNull(store.snapshotManager().latestSnapshot());
            Map<String, String> expectedProps = new HashMap<>();
            expectedProps.put("k1", "v1");
            expectedProps.put("k2", "v2");
            Map<String, String> snapshotProps = snapshot.properties();
            assertThat(snapshotProps).isNotNull();
            assertThat(snapshotProps).isEqualTo(expectedProps);
        }
    }

    @Test
    public void testManifestReplacementAcceptsLegacySnapshotWithoutUuid() throws Exception {
        TestFileStore store = createStore(false);
        RefreshState refreshState = new RefreshState(Collections.singletonMap("events@main", 7L));
        Snapshot snapshot =
                store.commitDataImpl(
                                Collections.singletonList(gen.next()),
                                gen::getPartition,
                                value -> 0,
                                false,
                                null,
                                null,
                                Collections.emptyList(),
                                (commit, committable) ->
                                        commit.commit(committable, false, refreshState))
                        .get(0);
        ObjectNode legacyJson = JsonSerdeUtil.fromJson(snapshot.toJson(), ObjectNode.class);
        legacyJson.remove("uuid");
        Snapshot legacy = Snapshot.fromJson(legacyJson.toString());
        store.fileIO()
                .overwriteFileUtf8(
                        store.snapshotManager().snapshotPath(snapshot.id()), legacyJson.toString());
        assertThat(store.snapshotManager().latestSnapshot().uuid()).isNull();
        try (FileStoreCommitImpl commit = store.newCommit()) {
            assertThat(
                            commit.replaceManifestList(
                                    legacy,
                                    legacy.totalRecordCount(),
                                    Pair.of(
                                            legacy.baseManifestList(),
                                            legacy.baseManifestListSize()),
                                    Pair.of(
                                            legacy.deltaManifestList(),
                                            legacy.deltaManifestListSize())))
                    .isTrue();
        }
        assertThat(store.readKvsFromSnapshot(2)).hasSize(1);
        assertThat(store.snapshotManager().snapshot(2).refreshState()).isEqualTo(refreshState);
    }
}
