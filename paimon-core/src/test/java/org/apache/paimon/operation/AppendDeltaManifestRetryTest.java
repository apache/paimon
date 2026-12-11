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
import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.RenamingSnapshotCommit;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.io.DataFileTestUtils;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.manifest.ManifestFileMeta;
import org.apache.paimon.manifest.ManifestList;
import org.apache.paimon.operation.commit.RetryCommitResult.AppendDeltaManifest;
import org.apache.paimon.partition.PartitionStatistics;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.FileSystemSchemaManager;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaUtils;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.AppendOnlyFileStoreTable;
import org.apache.paimon.table.CatalogEnvironment;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.StreamTableCommit;
import org.apache.paimon.table.sink.StreamTableWrite;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.utils.Pair;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.spy;

/** Publication retry tests with real append data and a second writer on the same branch. */
class AppendDeltaManifestRetryTest {

    @TempDir java.nio.file.Path tempDir;

    enum Publication {
        CONFLICT,
        DUPLICATE_FILES,
        ROW_TRACKING,
        UNKNOWN,
        PUBLISHED_THEN_THREW
    }

    @Test
    void testChangedMetadataOfSameFile() {
        byte[] embeddedIndex = {1};
        ManifestEntry entry =
                ManifestEntry.create(
                        FileKind.ADD,
                        BinaryRow.EMPTY_ROW,
                        0,
                        1,
                        DataFileTestUtils.newFile().copy(embeddedIndex));
        List<ManifestEntry> entries = Collections.singletonList(entry);
        AppendDeltaManifest delta = new AppendDeltaManifest(Pair.of("list", 1L), entries);
        assertThat(delta.matches(entries)).isTrue();
        embeddedIndex[0] = 2;
        assertThat(delta.matches(entries)).isFalse();
    }

    @ParameterizedTest
    @EnumSource(Publication.class)
    void testAppendRetry(Publication publication) throws Exception {
        LocalFileIO io = LocalFileIO.create();
        Path path = new Path(tempDir.toUri());
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .option(CoreOptions.BUCKET.key(), "-1")
                        .option(
                                CoreOptions.ROW_TRACKING_ENABLED.key(),
                                String.valueOf(publication == Publication.ROW_TRACKING))
                        .option(
                                CoreOptions.COMMIT_DISCARD_DUPLICATE_FILES.key(),
                                String.valueOf(publication == Publication.DUPLICATE_FILES))
                        .build();
        TableSchema tableSchema =
                SchemaUtils.forceCommit(new FileSystemSchemaManager(io, path), schema);
        CatalogEnvironment environment = spy(CatalogEnvironment.empty());
        AppendOnlyFileStoreTable table =
                new AppendOnlyFileStoreTable(io, path, tableSchema, environment);
        List<CommitMessage> messages = write(table, "writer", 1);
        List<CommitMessage> competing =
                publication == Publication.DUPLICATE_FILES ? messages : write(table, "other", 2);
        List<Snapshot> attempts = new ArrayList<>();
        RenamingSnapshotCommit publisher =
                new RenamingSnapshotCommit(table.snapshotManager(), Lock.empty()) {
                    @Override
                    protected boolean commitImpl(
                            @Nullable String baseSnapshotUuid,
                            Snapshot snapshot,
                            String branch,
                            List<PartitionStatistics> statistics)
                            throws Exception {
                        attempts.add(snapshot);
                        if (attempts.size() == 1) {
                            if (publication == Publication.PUBLISHED_THEN_THREW) {
                                assertThat(
                                                super.commitImpl(
                                                        baseSnapshotUuid,
                                                        snapshot,
                                                        branch,
                                                        statistics))
                                        .isTrue();
                                throw new IOException("Lost publication response");
                            }
                            try (StreamTableCommit other = table.newCommit("other")) {
                                other.commit(1, competing);
                            }
                            if (publication == Publication.UNKNOWN) {
                                throw new IOException("Unknown publication outcome");
                            }
                        }
                        return super.commitImpl(baseSnapshotUuid, snapshot, branch, statistics);
                    }
                };
        doReturn(publisher).when(environment).snapshotCommit(any(), any(), eq("writer"));

        try (StreamTableCommit commit = table.newCommit("writer")) {
            commit.commit(1, messages);
        }

        Snapshot latest = table.latestSnapshot().get();
        Snapshot first = attempts.get(0);
        ManifestList manifests = table.store().manifestListFactory().create();
        List<ManifestFileMeta> firstDelta = manifests.readDeltaManifests(first);
        assertThat(firstDelta).hasSize(1);
        if (publication == Publication.PUBLISHED_THEN_THREW) {
            assertThat(attempts).hasSize(1);
            assertThat(latest.deltaManifestList()).isEqualTo(first.deltaManifestList());
        } else {
            assertThat(attempts).hasSize(2);
            assertThat(latest.baseManifestList()).isNotEqualTo(first.baseManifestList());
            if (publication == Publication.CONFLICT) {
                assertThat(latest.deltaManifestList()).isEqualTo(first.deltaManifestList());
                assertThat(manifests.readDeltaManifests(latest)).isEqualTo(firstDelta);
            } else {
                assertThat(latest.deltaManifestList()).isNotEqualTo(first.deltaManifestList());
                assertThat(manifests.readDeltaManifests(latest))
                        .doesNotContainAnyElementsOf(firstDelta);
            }
        }

        ReadBuilder read = table.newReadBuilder();
        List<Integer> rows = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                read.newRead().createReader(read.newScan().plan().splits())) {
            reader.forEachRemaining(row -> rows.add(row.getInt(0)));
        }
        if (publication == Publication.DUPLICATE_FILES
                || publication == Publication.PUBLISHED_THEN_THREW) {
            assertThat(rows).containsExactly(1);
        } else {
            assertThat(rows).containsExactlyInAnyOrder(1, 2);
        }
    }

    private List<CommitMessage> write(AppendOnlyFileStoreTable table, String user, int id)
            throws Exception {
        try (StreamTableWrite write = table.newWrite(user)) {
            write.write(GenericRow.of(id));
            return write.prepareCommit(true, 1);
        }
    }
}
