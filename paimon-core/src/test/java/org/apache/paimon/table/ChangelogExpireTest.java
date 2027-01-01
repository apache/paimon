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

package org.apache.paimon.table;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.manifest.ManifestFileMeta;
import org.apache.paimon.manifest.ManifestList;
import org.apache.paimon.options.ExpireConfig;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.sink.StreamTableCommit;
import org.apache.paimon.table.sink.StreamTableWrite;
import org.apache.paimon.table.sink.StreamWriteBuilder;
import org.apache.paimon.table.sink.TableCommitImpl;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.utils.ChangelogManager;
import org.apache.paimon.utils.FileStorePathFactory;
import org.apache.paimon.utils.SnapshotManager;
import org.apache.paimon.utils.TraceableFileIO;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

import static org.apache.paimon.options.CatalogOptions.CACHE_ENABLED;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

/** Test for changelog expire. */
public class ChangelogExpireTest extends IndexFileExpireTableTest {

    @BeforeEach
    public void beforeEachBase() throws Exception {
        CatalogContext context =
                CatalogContext.create(
                        new Path(TraceableFileIO.SCHEME + "://" + tempPath.toString()));
        context.options().set(CACHE_ENABLED.key(), "false");
        Catalog catalog = CatalogFactory.createCatalog(context);
        Identifier identifier = new Identifier("default", "T");
        catalog.createDatabase(identifier.getDatabaseName(), true);
        Schema schema =
                Schema.newBuilder()
                        .column("pt", DataTypes.INT())
                        .column("pk", DataTypes.INT())
                        .column("col1", DataTypes.INT())
                        .partitionKeys("pt")
                        .primaryKey("pk", "pt")
                        .option("changelog-producer", "input")
                        .option("changelog.num-retained.max", "40")
                        .option("snapshot.num-retained.max", "39")
                        .options(tableOptions().toMap())
                        .build();
        catalog.createTable(identifier, schema, true);
        table = (FileStoreTable) catalog.getTable(identifier);
        commitUser = UUID.randomUUID().toString();
    }

    @Test
    public void testChangelogExpire() throws Exception {
        ExpireConfig expireConfig =
                ExpireConfig.builder().changelogRetainMax(40).snapshotRetainMax(39).build();
        prepareExpireTable();
        ExpireChangelogImpl expire =
                (ExpireChangelogImpl) table.newExpireChangelog().config(expireConfig);

        ExpireSnapshotsImpl expireSnapshots =
                (ExpireSnapshotsImpl) table.newExpireSnapshots().config(expireConfig);
        expireSnapshots.expireUntil(1, 7);
        assertThatCode(() -> expire.expireUntil(1, 6)).doesNotThrowAnyException();
    }

    @Test
    public void testIndependentExpireLimits() throws Exception {
        prepareExpireTable();
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.SNAPSHOT_NUM_RETAINED_MIN.key(), "1");
        options.put(CoreOptions.SNAPSHOT_NUM_RETAINED_MAX.key(), "1");
        options.put(CoreOptions.CHANGELOG_NUM_RETAINED_MAX.key(), "2");
        options.put(CoreOptions.SNAPSHOT_EXPIRE_LIMIT.key(), "3");
        options.put(CoreOptions.CHANGELOG_EXPIRE_LIMIT.key(), "1");
        table = table.copy(options);

        try (TableCommitImpl commit = table.newCommit(commitUser)) {
            commit.expireSnapshots();
        }

        // Snapshots 1-3 become long-lived changelogs, but only changelog 1 expires.
        assertThat(table.snapshotManager().earliestSnapshotId()).isEqualTo(4L);
        assertThat(table.changelogManager().earliestLongLivedChangelogId()).isEqualTo(2L);
        assertThat(table.changelogManager().latestLongLivedChangelogId()).isEqualTo(3L);
    }

    @Test
    public void testChangelogExpireWithUncleanedManifestLists() throws Exception {
        Map<String, String> dynamicOptions = new HashMap<>();
        dynamicOptions.put(CoreOptions.SNAPSHOT_NUM_RETAINED_MIN.key(), "1");
        dynamicOptions.put(CoreOptions.SNAPSHOT_NUM_RETAINED_MAX.key(), "1");
        dynamicOptions.put(CoreOptions.CHANGELOG_NUM_RETAINED_MAX.key(), "3");
        table = table.copy(dynamicOptions);

        StreamWriteBuilder writeBuilder = table.newStreamWriteBuilder();
        StreamTableWrite write = writeBuilder.newWrite();
        StreamTableCommit commit = writeBuilder.newCommit();

        write(write, createRow(1, 0, 1, 10));
        commit.commit(1, write.prepareCommit(true, 1));

        // Save snapshot-1's manifest list files before they get cleaned
        SnapshotManager snapshotManager = table.snapshotManager();
        FileStorePathFactory pathFactory = table.store().pathFactory();
        FileIO fileIO = table.fileIO();
        Snapshot snapshot1 = snapshotManager.snapshot(1);
        Path manifestDir = pathFactory.manifestPath();
        Path baseSaved = new Path(manifestDir, snapshot1.baseManifestList() + ".saved");
        Path deltaSaved = new Path(manifestDir, snapshot1.deltaManifestList() + ".saved");
        fileIO.copyFile(
                pathFactory.toManifestListPath(snapshot1.baseManifestList()), baseSaved, false);
        fileIO.copyFile(
                pathFactory.toManifestListPath(snapshot1.deltaManifestList()), deltaSaved, false);

        write(write, createRow(1, 0, 2, 20));
        commit.commit(2, write.prepareCommit(true, 2));
        write(write, createRow(1, 0, 3, 30));
        commit.commit(3, write.prepareCommit(true, 3));

        // Copy back changelog-1's manifest list files, simulating SnapshotDeletion failure
        fileIO.copyFile(
                baseSaved, pathFactory.toManifestListPath(snapshot1.baseManifestList()), true);
        fileIO.copyFile(
                deltaSaved, pathFactory.toManifestListPath(snapshot1.deltaManifestList()), true);

        // expire changelog-1
        write(write, createRow(1, 0, 4, 40));
        commit.commit(4, write.prepareCommit(true, 4));

        write.close();
        commit.close();
        Snapshot snapshot4 = snapshotManager.snapshot(4);
        ManifestList manifestList = table.store().manifestListFactory().create();
        for (ManifestFileMeta manifest : manifestList.readDataManifests(snapshot4)) {
            assertThat(fileIO.exists(pathFactory.toManifestFilePath(manifest.fileName()))).isTrue();
        }
    }

    @Test
    public void testExpireWithMiddleChangelogNotFound() throws Exception {
        StreamWriteBuilder writeBuilder = table.newStreamWriteBuilder();
        StreamTableWrite write = writeBuilder.newWrite();
        StreamTableCommit commit = writeBuilder.newCommit();
        for (int i = 1; i <= 10; i++) {
            write(write, createRow(1, 0, i, i * 10));
            commit.commit(i, write.prepareCommit(true, i));
        }
        write.close();
        commit.close();

        SnapshotManager snapshotManager = table.snapshotManager();
        long latestSnapshotId = snapshotManager.latestSnapshotId();

        // changelogRetainMax > snapshotRetainMax to ensure changelogDecoupled=true
        ExpireConfig expireConfig =
                ExpireConfig.builder()
                        .changelogRetainMax((int) latestSnapshotId)
                        .changelogRetainMin(1)
                        .changelogTimeRetain(Duration.ofMillis(0))
                        .snapshotRetainMax(1)
                        .snapshotRetainMin(1)
                        .build();
        ExpireSnapshotsImpl expireSnapshots =
                (ExpireSnapshotsImpl) table.newExpireSnapshots().config(expireConfig);
        expireSnapshots.expire();

        ChangelogManager changelogManager = table.changelogManager();
        FileIO fileIO = table.fileIO();
        long latestChangelogId = changelogManager.latestLongLivedChangelogId();
        long earliestChangelogId = changelogManager.earliestLongLivedChangelogId();

        // Delete a middle changelog to simulate concurrent deletion
        long middleId = (earliestChangelogId + latestChangelogId) / 2;
        assertThat(fileIO.exists(changelogManager.longLivedChangelogPath(middleId))).isTrue();
        fileIO.deleteQuietly(changelogManager.longLivedChangelogPath(middleId));

        int expectedDeleted = 0;
        for (long id = earliestChangelogId; id < latestChangelogId; id++) {
            if (changelogManager.longLivedChangelogExists(id)) {
                expectedDeleted++;
            }
        }
        assertThat(expectedDeleted).isLessThan((int) (latestChangelogId - earliestChangelogId));

        ExpireChangelogImpl expire =
                (ExpireChangelogImpl) table.newExpireChangelog().config(expireConfig);

        // should not throw even though a middle changelog is missing, and the count excludes it
        assertThat(expire.expire()).isEqualTo(expectedDeleted);

        // earliest should be advanced past the deleted range
        assertThat(changelogManager.earliestLongLivedChangelogId()).isEqualTo(latestChangelogId);
        assertThat(changelogManager.longLivedChangelogExists(latestChangelogId)).isTrue();
    }

    @Test
    public void testDeleteChangelogFileRequiresActualRemoval() throws Exception {
        LocalFileIO fileIO = new LocalFileIO();
        java.nio.file.Path tempDir = java.nio.file.Files.createTempDirectory("changelog-delete");
        Path dir = new Path(tempDir.toString());
        try {
            Path removed = new Path(dir, "changelog-1");
            fileIO.writeFile(removed, "{}", false);
            assertThat(ExpireChangelogImpl.deleteChangelogFile(fileIO, removed)).isTrue();
            assertThat(fileIO.exists(removed)).isFalse();

            Path blocked = new Path(dir, "changelog-2");
            assertThat(fileIO.mkdirs(blocked)).isTrue();
            fileIO.writeFile(new Path(blocked, "keep"), "x", false);
            assertThat(ExpireChangelogImpl.deleteChangelogFile(fileIO, blocked)).isFalse();
            assertThat(fileIO.exists(blocked)).isTrue();
        } finally {
            fileIO.delete(dir, true);
        }
    }

    @Test
    public void testExpireAllDeletedCountSkipsMissingChangelog() throws Exception {
        StreamWriteBuilder writeBuilder = table.newStreamWriteBuilder();
        StreamTableWrite write = writeBuilder.newWrite();
        StreamTableCommit commit = writeBuilder.newCommit();
        for (int i = 1; i <= 10; i++) {
            write(write, createRow(1, 0, i, i * 10));
            commit.commit(i, write.prepareCommit(true, i));
        }
        write.close();
        commit.close();

        SnapshotManager snapshotManager = table.snapshotManager();
        long latestSnapshotId = snapshotManager.latestSnapshotId();

        // changelogRetainMax > snapshotRetainMax to ensure changelogDecoupled=true
        ExpireConfig expireConfig =
                ExpireConfig.builder()
                        .changelogRetainMax((int) latestSnapshotId)
                        .changelogRetainMin(1)
                        .changelogTimeRetain(Duration.ofMillis(0))
                        .snapshotRetainMax(1)
                        .snapshotRetainMin(1)
                        .build();
        ExpireSnapshotsImpl expireSnapshots =
                (ExpireSnapshotsImpl) table.newExpireSnapshots().config(expireConfig);
        expireSnapshots.expire();

        ChangelogManager changelogManager = table.changelogManager();
        FileIO fileIO = table.fileIO();
        long latestChangelogId = changelogManager.latestLongLivedChangelogId();
        long earliestChangelogId = changelogManager.earliestLongLivedChangelogId();

        long middleId = (earliestChangelogId + latestChangelogId) / 2;
        assertThat(fileIO.exists(changelogManager.longLivedChangelogPath(middleId))).isTrue();
        fileIO.deleteQuietly(changelogManager.longLivedChangelogPath(middleId));

        int existing = 0;
        for (long id = earliestChangelogId; id <= latestChangelogId; id++) {
            if (changelogManager.longLivedChangelogExists(id)) {
                existing++;
            }
        }
        assertThat(existing).isEqualTo((int) (latestChangelogId - earliestChangelogId));

        ExpireChangelogImpl expire = (ExpireChangelogImpl) table.newExpireChangelog();
        assertThat(expire.expireAllDeletedCount()).isEqualTo(existing);
        assertThat(changelogManager.latestLongLivedChangelogId()).isNull();
        assertThat(changelogManager.earliestLongLivedChangelogId()).isNull();
    }
}
