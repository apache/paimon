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
import org.apache.paimon.RefreshState;
import org.apache.paimon.Snapshot;
import org.apache.paimon.TestFileStore;
import org.apache.paimon.fs.Path;
import org.apache.paimon.io.CompactIncrement;
import org.apache.paimon.io.DataIncrement;
import org.apache.paimon.manifest.ManifestCommittable;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.manifest.ManifestFile;
import org.apache.paimon.schema.FileSystemSchemaManager;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.types.DataTypes;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Collections;
import java.util.ConcurrentModificationException;

import static org.apache.paimon.utils.Preconditions.checkNotNull;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for publishing refresh progress with a target snapshot. */
public class RefreshStateCommitTest extends FileStoreCommitTestBase {

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testRefreshStateOnEmptyCommit(boolean overwrite) throws Exception {
        TestFileStore store =
                createStore(
                        false,
                        Collections.singletonMap(
                                CoreOptions.DYNAMIC_PARTITION_OVERWRITE.key(), "false"));
        store.commitData(generateDataList(1), gen::getPartition, kv -> 0);
        Snapshot initial = checkNotNull(store.snapshotManager().latestSnapshot());
        RefreshState refreshState = new RefreshState(Collections.singletonMap("events@main", 7L));

        try (FileStoreCommitImpl commit = store.newCommit()) {
            commit.ignoreEmptyCommit(true);
            ManifestCommittable refresh = new ManifestCommittable(1);
            refresh.setRefreshState(refreshState);
            int snapshots =
                    overwrite
                            ? commit.overwritePartition(Collections.emptyMap(), refresh)
                            : commit.commit(refresh, false);
            assertThat(snapshots).isEqualTo(1);

            Snapshot refreshed = checkNotNull(store.snapshotManager().latestSnapshot());
            assertThat(refreshed.id()).isEqualTo(initial.id() + 1);
            assertThat(refreshed.refreshState()).isEqualTo(refreshState);
            assertThat(refreshed.properties()).isNull();
            assertThat(store.readKvsFromSnapshot(refreshed.id())).hasSize(overwrite ? 0 : 1);

            commit.ignoreEmptyCommit(false);
            assertThat(commit.commit(new ManifestCommittable(2), false)).isEqualTo(1);
            Snapshot metadata = checkNotNull(store.snapshotManager().latestSnapshot());
            assertThat(metadata.refreshState()).isEqualTo(refreshState);
        }

        store.commitData(generateDataList(1), gen::getPartition, kv -> 0);
        assertThat(checkNotNull(store.snapshotManager().latestSnapshot()).refreshState()).isNull();
    }

    @Test
    public void testEmptyDynamicOverwriteRejectsRefreshState() throws Exception {
        TestFileStore store = createStore(false);
        store.options().toConfiguration().set(CoreOptions.DYNAMIC_PARTITION_OVERWRITE, true);
        ManifestCommittable refresh = new ManifestCommittable(1);
        refresh.setRefreshState(new RefreshState(Collections.singletonMap("events@main", 7L)));

        try (FileStoreCommitImpl commit = store.newCommit()) {
            assertThatThrownBy(() -> commit.overwritePartition(Collections.emptyMap(), refresh))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("empty dynamic partition overwrite");
        }
        assertThat(store.snapshotManager().latestSnapshot()).isNull();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testRefreshStateRejectsCompactionChanges(boolean overwrite) throws Exception {
        TestFileStore store = createStore(false);
        store.commitData(generateDataList(1), gen::getPartition, kv -> 0);
        Snapshot initial = checkNotNull(store.snapshotManager().latestSnapshot());
        ManifestFile manifestFile = store.manifestFileFactory().create();
        ManifestEntry entry =
                store.manifestListFactory().create().readDataManifests(initial).stream()
                        .flatMap(meta -> manifestFile.read(meta.fileName()).stream())
                        .findFirst()
                        .get();
        ManifestCommittable refresh = new ManifestCommittable(1);
        refresh.setRefreshState(new RefreshState(Collections.singletonMap("events@main", 7L)));
        refresh.addFileCommittable(
                new CommitMessageImpl(
                        entry.partition(),
                        entry.bucket(),
                        store.options().bucket(),
                        DataIncrement.emptyIncrement(),
                        new CompactIncrement(
                                Collections.singletonList(entry.file()),
                                Collections.emptyList(),
                                Collections.emptyList())));

        try (FileStoreCommitImpl commit = store.newCommit()) {
            assertThatThrownBy(
                            () -> {
                                if (overwrite) {
                                    commit.overwritePartition(Collections.emptyMap(), refresh);
                                } else {
                                    commit.commit(refresh, false);
                                }
                            })
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("cannot include compaction changes");
        }
        assertThat(store.snapshotManager().latestSnapshot()).isEqualTo(initial);
    }

    @ParameterizedTest
    @CsvSource({"false,false", "true,false", "false,true", "true,true"})
    public void testGuardedRefreshRejectsTargetChanges(boolean overwrite, boolean changeSchema)
            throws Exception {
        TestFileStore store = createStore(false);
        Snapshot expected =
                store.commitData(
                                Collections.singletonList(
                                        gen.nextInsert("20211111", 9, 2L, null, "base")),
                                gen::getPartition,
                                kv -> 0)
                        .get(0);
        FileSystemSchemaManager schemas =
                new FileSystemSchemaManager(store.fileIO(), store.options().path());
        TableSchema expectedSchema = schemas.latestOrThrow("Missing target schema");

        ManifestCommittable refresh = prepareLockRetryCommittable(store);
        refresh.setRefreshState(new RefreshState(Collections.singletonMap("events@main", 7L)));
        CommitMessageImpl message = (CommitMessageImpl) refresh.fileCommittables().get(0);
        Path stagedFile =
                store.pathFactory()
                        .createDataFilePathFactory(message.partition(), message.bucket())
                        .toPath(message.newFilesIncrement().newFiles().get(0));
        assertThat(store.fileIO().exists(stagedFile)).isTrue();

        if (changeSchema) {
            schemas.commitChanges(SchemaChange.addColumn("extra", DataTypes.INT()));
        } else {
            store.commitData(
                    Collections.singletonList(gen.nextInsert("20211112", 10, 3L, null, "winner")),
                    gen::getPartition,
                    kv -> 0);
        }
        Snapshot head = checkNotNull(store.snapshotManager().latestSnapshot());

        try (FileStoreCommitImpl commit = store.newCommit()) {
            commit.withExpectedSnapshot(expected, expectedSchema);
            assertThatThrownBy(
                            () -> {
                                if (overwrite) {
                                    commit.overwritePartition(Collections.emptyMap(), refresh);
                                } else {
                                    commit.commit(refresh, false);
                                }
                            })
                    .isInstanceOf(ConcurrentModificationException.class)
                    .hasMessageContaining(changeSchema ? "The schema of" : "The snapshot of");
            assertThat(commit.snapshotPublicationAttempted()).isFalse();
            assertThat(store.fileIO().exists(stagedFile)).isTrue();
            commit.abort(refresh.fileCommittables(), store.options().fileOperationThreadNum());
        }

        assertThat(store.fileIO().exists(stagedFile)).isFalse();
        assertThat(store.snapshotManager().latestSnapshot()).isEqualTo(head);
        assertThat(store.readKvsFromSnapshot(head.id())).hasSize(changeSchema ? 1 : 2);
    }
}
