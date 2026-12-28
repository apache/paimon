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
import org.apache.paimon.fs.FileStatus;
import org.apache.paimon.fs.Path;
import org.apache.paimon.manifest.ManifestCommittable;
import org.apache.paimon.table.ExpireSnapshotsImpl;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.sink.TableCommitImpl;
import org.apache.paimon.tag.TagTimeExpire;
import org.apache.paimon.utils.TagManager;
import org.apache.paimon.utils.TraceableFileIO;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression tests for the data loss fixed by protecting files restored by {@code
 * rollback_to_as_latest} with a permanent protection tag.
 *
 * <p>Rollback re-ADDs data files that a later snapshot had DELETEd (FileStoreCommitImpl
 * #rollbackToAsLatestOnceWithoutLock), breaking the invariant that expiration relies on: "a file
 * DELETEd in snapshot N is never referenced by snapshots > N". Expiration only skips files via tags
 * (ExpireSnapshotsImpl#cleanDataFileBatch), with no reachability check against retained snapshots.
 * Before the fix, once the protecting tag was gone (TTL expiry, expire_tags older_than, or
 * delete_tag), the next expiration physically deleted files still referenced by the latest
 * snapshot.
 *
 * <p>The fix creates a permanent protection tag in the core rollback commit and makes it immune to
 * TTL expiry, expire_tags(older_than) and delete_tag. These tests assert the restored files survive
 * each of those removal paths and remain readable.
 */
class RollbackToAsLatestExpireDataLossTest extends FileStoreCommitTestBase {

    private TestFileStore store;
    private FileStoreTable table;
    private Snapshot target;
    private KeyValue original;
    private KeyValue replacement;
    private KeyValue retained;
    private String root;

    private void setup(Map<String, String> options) throws Exception {
        store = createStore(false, 1, CoreOptions.ChangelogProducer.NONE, options);
        original = gen.nextInsert("20201110", 10, 1L, new int[] {1, 1}, "original");
        replacement = gen.nextInsert("20201111", 11, 2L, new int[] {2, 2}, "replacement");
        retained = gen.nextInsert("20201112", 12, 3L, new int[] {3, 3}, "retained");
        // snapshot 1: data file f (the rollback target)
        target =
                store.commitData(Collections.singletonList(original), gen::getPartition, kv -> 0)
                        .get(0);
        root = TraceableFileIO.SCHEME + "://" + tempDir.toString();
        table = FileStoreTableFactory.create(store.fileIO(), new Path(root));
    }

    /** Snapshot 2: OVERWRITE deletes f. Snapshot 3: appends another file. */
    private void overwriteAndAppend() throws Exception {
        store.overwriteData(
                Collections.singletonList(replacement),
                gen::getPartition,
                kv -> 0,
                Collections.emptyMap());
        store.commitData(Collections.singletonList(retained), gen::getPartition, kv -> 0);
    }

    private Snapshot rollback(String tagName) throws Exception {
        try (TableCommitImpl commit = table.newCommit("rollback-to-as-latest-test")) {
            assertThat(commit.rollbackToAsLatest(table.tagManager().getOrThrow(tagName))).isTrue();
        }
        return store.snapshotManager().latestSnapshot();
    }

    /** Expires snapshots 1 and 2 (snapshot 2's delta contains DELETE f). */
    private void expireSnapshots1And2() {
        ((ExpireSnapshotsImpl) store.newExpire(1, 1, Long.MAX_VALUE)).expireUntil(1, 3);
    }

    private void assertReadEquals(long snapshotId, KeyValue... expected) throws Exception {
        List<KeyValue> actual = store.readKvsFromSnapshot(snapshotId);
        assertThat(store.toKvMap(actual)).isEqualTo(store.toKvMap(Arrays.asList(expected)));
    }

    private List<String> protectionTags() {
        return table.tagManager()
                .tagNames(name -> name.startsWith(TagManager.ROLLBACK_TO_AS_LATEST_TAG_PREFIX));
    }

    private Set<Path> dataFiles() throws IOException {
        Set<Path> result = new HashSet<>();
        collectDataFiles(new Path(root), result);
        return result;
    }

    private void collectDataFiles(Path dir, Set<Path> out) throws IOException {
        for (FileStatus status : store.fileIO().listStatus(dir)) {
            if (status.isDir()) {
                collectDataFiles(status.getPath(), out);
            } else if (status.getPath().getName().startsWith("data-")) {
                out.add(status.getPath());
            }
        }
    }

    /**
     * T1 (main hole, fixed): rollback via a user tag with TTL. The rollback creates a permanent
     * protection tag, so after the user tag's TTL expires the restored file f survives snapshot
     * expiration and the rolled-back latest still reads correctly.
     */
    @Test
    public void testUserTagTtlExpiryKeepsRestoredFiles() throws Exception {
        setup(new HashMap<>());
        Path f = dataFiles().iterator().next();
        assertThat(dataFiles()).hasSize(1);
        table.tagManager()
                .createTag(
                        target, "user-tag", Duration.ofMillis(1), Collections.emptyList(), false);
        overwriteAndAppend();
        Snapshot rolledBack = rollback("user-tag");
        // sanity: before expiration the rolled-back latest reads correctly
        assertReadEquals(rolledBack.id(), original);

        Thread.sleep(20);
        // same order as TableCommitImpl#maintain: tag expiration runs before snapshot expiration
        TagTimeExpire.create(store.snapshotManager(), table.tagManager(), Collections.emptyList())
                .expire();
        assertThat(table.tagManager().tagExists("user-tag")).isFalse();
        assertThat(protectionTags()).hasSize(1);

        expireSnapshots1And2();

        assertThat(dataFiles()).contains(f);
        assertReadEquals(rolledBack.id(), original);
    }

    /**
     * T2 (second hole, fixed): expire_tags(older_than) must not remove the protection tag. A normal
     * tag without TTL is still removed by older_than, proving the skip is specific to protection
     * tags. The restored file f survives expiration.
     */
    @Test
    public void testExpireTagsOlderThanKeepsProtectionTag() throws Exception {
        setup(new HashMap<>());
        Path f = dataFiles().iterator().next();
        String protectionTag = "rollback-to-as-latest-" + target.id() + "-" + UUID.randomUUID();
        // an existing protection tag, as created by a previous rollback to the same snapshot
        table.tagManager().createTag(target, protectionTag, null, Collections.emptyList(), false);
        // a normal tag without TTL, to prove older_than still removes non-protection tags
        table.tagManager().createTag(target, "old-user-tag", null, Collections.emptyList(), false);
        overwriteAndAppend();
        Snapshot rolledBack = rollback(protectionTag);
        assertReadEquals(rolledBack.id(), original);
        // the rollback reused the existing protection tag instead of adding another one
        assertThat(protectionTags()).containsExactly(protectionTag);

        // mimics the expire_tags(older_than => ...) procedure
        TagTimeExpire.create(store.snapshotManager(), table.tagManager(), Collections.emptyList())
                .withOlderThanTime(LocalDateTime.now().plusDays(1))
                .expire();
        assertThat(table.tagManager().tagExists(protectionTag)).isTrue();
        assertThat(table.tagManager().tagExists("old-user-tag")).isFalse();

        expireSnapshots1And2();

        assertThat(dataFiles()).contains(f);
        assertReadEquals(rolledBack.id(), original);
    }

    /**
     * T3 (control): identical to T1 but a permanent protection tag is kept. Tag expiration removes
     * only the user tag; expiration must keep f. Proves the protection in T1 comes from the tag,
     * not from the test scaffolding.
     */
    @Test
    public void testProtectionTagKeepsRestoredFiles() throws Exception {
        setup(new HashMap<>());
        Path f = dataFiles().iterator().next();
        table.tagManager()
                .createTag(target, "user-tag", Duration.ZERO, Collections.emptyList(), false);
        String protectionTag = "rollback-to-as-latest-" + target.id() + "-" + UUID.randomUUID();
        table.tagManager().createTag(target, protectionTag, null, Collections.emptyList(), false);
        overwriteAndAppend();
        Snapshot rolledBack = rollback(protectionTag);

        Thread.sleep(20);
        TagTimeExpire.create(store.snapshotManager(), table.tagManager(), Collections.emptyList())
                .expire();
        assertThat(table.tagManager().tagExists("user-tag")).isFalse();
        assertThat(table.tagManager().tagExists(protectionTag)).isTrue();

        expireSnapshots1And2();

        assertThat(dataFiles()).contains(f);
        assertReadEquals(rolledBack.id(), original);
    }

    /**
     * T4 (control): no rollback involved. Normal expiration deletes the overwritten file and the
     * latest snapshot reads correctly. Validates the scaffolding itself.
     */
    @Test
    public void testNormalExpireWithoutRollbackIsCorrect() throws Exception {
        setup(new HashMap<>());
        Path f = dataFiles().iterator().next();
        overwriteAndAppend();
        long latest = store.snapshotManager().latestSnapshotId();

        expireSnapshots1And2();

        assertThat(dataFiles()).doesNotContain(f);
        assertReadEquals(latest, replacement, retained);
    }

    /**
     * T5 (end-to-end, fixed): drives the real TableCommitImpl#maintain path. After rollback, the
     * next (empty) commit runs maintain synchronously with aggressive expiration. The user tag
     * expires but the protection tag keeps f, so the latest snapshot still reads correctly.
     */
    @Test
    public void testNextCommitMaintainKeepsRestoredFile() throws Exception {
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.SNAPSHOT_NUM_RETAINED_MIN.key(), "1");
        options.put(CoreOptions.SNAPSHOT_NUM_RETAINED_MAX.key(), "1");
        options.put(CoreOptions.SNAPSHOT_TIME_RETAINED.key(), "1 ms");
        options.put(CoreOptions.SNAPSHOT_EXPIRE_EXECUTION_MODE.key(), "sync");
        setup(options);
        Path f = dataFiles().iterator().next();
        table.tagManager()
                .createTag(
                        target, "user-tag", Duration.ofMillis(1), Collections.emptyList(), false);
        overwriteAndAppend();

        try (TableCommitImpl commit = table.newCommit("e2e-user")) {
            assertThat(commit.rollbackToAsLatest(table.tagManager().getOrThrow("user-tag")))
                    .isTrue();
            Snapshot rolledBack = store.snapshotManager().latestSnapshot();
            assertReadEquals(rolledBack.id(), original);

            Thread.sleep(50);
            // empty commit: expireForEmptyCommit defaults to true, and batchCommitted (set by
            // rollback) makes maintain run synchronously on this instance
            commit.commit(new ManifestCommittable(100L));

            assertThat(table.tagManager().tagExists("user-tag")).isFalse();
            assertThat(protectionTags()).hasSize(1);
            assertThat(dataFiles()).contains(f);
            assertReadEquals(store.snapshotManager().latestSnapshotId(), original);
        }
    }

    /**
     * T6: delete_tag must reject a protection tag, and the restored file must survive expiration.
     */
    @Test
    public void testDeleteProtectionTagRejected() throws Exception {
        setup(new HashMap<>());
        Path f = dataFiles().iterator().next();
        table.tagManager().createTag(target, "user-tag", null, Collections.emptyList(), false);
        overwriteAndAppend();
        Snapshot rolledBack = rollback("user-tag");
        String protectionTag = protectionTags().get(0);

        assertThatThrownBy(() -> table.deleteTag(protectionTag))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("protection tag");
        assertThatThrownBy(
                        () -> table.tagManager().deleteTag(protectionTag, Collections.emptyList()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(table.tagManager().tagExists(protectionTag)).isTrue();

        expireSnapshots1And2();

        assertThat(dataFiles()).contains(f);
        assertReadEquals(rolledBack.id(), original);
    }

    /** T7: renameTag must reject a protection tag (closing the rename-then-delete bypass). */
    @Test
    public void testRenameProtectionTagRejected() throws Exception {
        setup(new HashMap<>());
        table.tagManager().createTag(target, "user-tag", null, Collections.emptyList(), false);
        overwriteAndAppend();
        rollback("user-tag");
        String protectionTag = protectionTags().get(0);

        assertThatThrownBy(() -> table.tagManager().renameTag(protectionTag, "renamed"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("protection tag");
        assertThat(table.tagManager().tagExists(protectionTag)).isTrue();
        assertThat(table.tagManager().tagExists("renamed")).isFalse();
    }

    /** T8: repeated rollbacks to the same snapshot reuse one protection tag (no accumulation). */
    @Test
    public void testRepeatedRollbackReusesProtectionTag() throws Exception {
        setup(new HashMap<>());
        table.tagManager().createTag(target, "user-tag", null, Collections.emptyList(), false);
        overwriteAndAppend();

        rollback("user-tag");
        assertThat(protectionTags()).hasSize(1);

        rollback("user-tag");
        assertThat(protectionTags()).hasSize(1);
    }

    /**
     * T9 (shadowing): rollbacks to different snapshots create protection tags at different snapshot
     * ids. Expiration builds the data-file skip set from the nearest previous tag, so a nearer
     * protection tag can shadow an older one. The restored file f is referenced by the older target
     * and by the rolled-back latest, but not by the intermediate snapshots, so the nearer tag's
     * skipper misses it. Expiration must honor all protection tags, not only the nearest.
     */
    @Test
    public void testProtectionTagNotShadowedByNearerTag() throws Exception {
        setup(new HashMap<>());
        Path f = dataFiles().iterator().next();
        // snapshot 1: f (target A). snapshot 2: OVERWRITE deletes f. snapshot 3: appends another.
        overwriteAndAppend();
        Snapshot snapshot3 = store.snapshotManager().latestSnapshot();
        table.tagManager().createTag(target, "tagA", null, Collections.emptyList(), false);
        table.tagManager().createTag(snapshot3, "tagB", null, Collections.emptyList(), false);

        // rollback to snapshot 1 (protection tag at 1), then to snapshot 3 (protection tag at 3),
        // then back to snapshot 1. The latest references f again, but the snapshot 3 protection tag
        // is nearer than the snapshot 1 protection tag for the DELETE-f delta of the middle
        // rollback.
        rollback("tagA");
        rollback("tagB");
        Snapshot rolledBack = rollback("tagA");
        assertReadEquals(rolledBack.id(), original);
        assertThat(protectionTags()).hasSize(2);

        // expire through the middle rollback's DELETE-f delta; the snapshot 3 tag would shadow the
        // snapshot 1 tag if expiration only honored the nearest previous tag.
        ((ExpireSnapshotsImpl) store.newExpire(1, 1, Long.MAX_VALUE))
                .expireUntil(1, rolledBack.id());

        assertThat(dataFiles()).contains(f);
        assertReadEquals(rolledBack.id(), original);
    }
}
