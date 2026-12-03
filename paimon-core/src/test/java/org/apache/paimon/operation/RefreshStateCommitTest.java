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
import org.apache.paimon.manifest.ManifestCommittable;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Collections;

import static org.apache.paimon.utils.Preconditions.checkNotNull;
import static org.assertj.core.api.Assertions.assertThat;

/** Tests for publishing refresh progress with a target snapshot. */
public class RefreshStateCommitTest extends FileStoreCommitTestBase {

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testRefreshStateOnEmptyCommit(boolean overwrite) throws Exception {
        TestFileStore store = createStore(false);
        store.commitData(generateDataList(1), gen::getPartition, kv -> 0);
        Snapshot initial = checkNotNull(store.snapshotManager().latestSnapshot());
        RefreshState refreshState = new RefreshState(Collections.singletonMap("events@main", 7L));

        try (FileStoreCommitImpl commit = store.newCommit()) {
            commit.ignoreEmptyCommit(true);
            ManifestCommittable refresh = new ManifestCommittable(1);
            int snapshots =
                    overwrite
                            ? commit.overwritePartition(
                                    Collections.emptyMap(), refresh, refreshState)
                            : commit.commit(refresh, false, refreshState);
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
    public void testEmptyDynamicOverwritePublishesProgressWithoutDeletingRows() throws Exception {
        TestFileStore store = createStore(false);
        store.commitData(generateDataList(1), gen::getPartition, kv -> 0);
        Snapshot initial = checkNotNull(store.snapshotManager().latestSnapshot());
        store.options().toConfiguration().set(CoreOptions.DYNAMIC_PARTITION_OVERWRITE, true);
        ManifestCommittable refresh = new ManifestCommittable(1);
        RefreshState refreshState = new RefreshState(Collections.singletonMap("events@main", 7L));

        try (FileStoreCommitImpl commit = store.newCommit()) {
            assertThat(commit.overwritePartition(Collections.emptyMap(), refresh)).isZero();
            assertThat(commit.overwritePartition(Collections.emptyMap(), refresh, refreshState))
                    .isEqualTo(1);
        }
        Snapshot latest = checkNotNull(store.snapshotManager().latestSnapshot());
        assertThat(latest.id()).isEqualTo(initial.id() + 1);
        assertThat(latest.refreshState()).isEqualTo(refreshState);
        assertThat(store.readKvsFromSnapshot(latest.id())).hasSize(1);
    }
}
