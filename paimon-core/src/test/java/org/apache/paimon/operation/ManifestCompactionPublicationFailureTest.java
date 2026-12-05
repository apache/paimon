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
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogSnapshotCommit;
import org.apache.paimon.catalog.RenamingSnapshotCommit;
import org.apache.paimon.catalog.SnapshotCommit;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.serializer.InternalRowSerializer;
import org.apache.paimon.fs.Path;
import org.apache.paimon.manifest.ManifestFileMeta;
import org.apache.paimon.options.Options;
import org.apache.paimon.partition.PartitionStatistics;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.rest.RESTApi;
import org.apache.paimon.rest.RESTCatalog;
import org.apache.paimon.rest.RESTCatalogInternalOptions;
import org.apache.paimon.rest.RESTCatalogOptions;
import org.apache.paimon.rest.RESTTokenFileIO;
import org.apache.paimon.rest.requests.CommitTableRequest;
import org.apache.paimon.rest.responses.CommitTableResponse;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.CatalogEnvironment;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.TableTestBase;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.source.snapshot.SnapshotReader;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.utils.SnapshotManager;
import org.apache.paimon.utils.TraceableFileIO;

import okhttp3.mockwebserver.Dispatcher;
import okhttp3.mockwebserver.MockResponse;
import okhttp3.mockwebserver.MockWebServer;
import okhttp3.mockwebserver.RecordedRequest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import static org.apache.paimon.testutils.assertj.PaimonAssertions.anyCauseMatches;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests cleanup according to whether manifest compaction could have published its snapshot. */
class ManifestCompactionPublicationFailureTest extends TableTestBase {

    @ParameterizedTest
    @ValueSource(ints = {2, 3})
    void testLeaseFailureBeforePublicationCleansMetadata(int failValidation) throws Exception {
        FileStoreTable table = createTable();
        Snapshot before = table.snapshotManager().latestSnapshot();
        Set<String> metadataBefore = metadataNames(table);
        int[] validations = {0};
        int[] publications = {0};
        Lock lock =
                new Lock() {
                    @Override
                    public AutoCloseable acquire() {
                        return () -> {};
                    }

                    @Override
                    public void ensureValid() {
                        if (++validations[0] == failValidation) {
                            throw new IllegalStateException("Injected lease expiry");
                        }
                    }

                    @Override
                    public void close() {}
                };
        SnapshotCommit publisher =
                new RenamingSnapshotCommit(table.snapshotManager(), lock) {
                    @Override
                    protected boolean commitImpl(
                            String baseSnapshotUuid,
                            Snapshot snapshot,
                            String branch,
                            List<PartitionStatistics> statistics)
                            throws Exception {
                        publications[0]++;
                        return super.commitImpl(baseSnapshotUuid, snapshot, branch, statistics);
                    }
                };

        assertThatThrownBy(() -> compactManifests(withPublisher(table, publisher)))
                .hasRootCauseMessage("Injected lease expiry");
        assertThat(publications[0]).isEqualTo(failValidation == 2 ? 0 : 1);
        assertThat(table.snapshotManager().latestSnapshot()).isEqualTo(before);
        assertThat(metadataNames(table)).isEqualTo(metadataBefore);
        assertThat(read(table)).containsExactlyInAnyOrder(GenericRow.of(1, 0), GenericRow.of(2, 0));
    }

    @Test
    void testRejectedPublicationCleansMetadataBeforeRetry() throws Exception {
        FileStoreTable table = createTableWithSharedManifest();
        Snapshot before = table.snapshotManager().latestSnapshot();
        Set<String> metadataBefore = metadataNames(table);
        List<ManifestFileMeta> original = manifests(table, before);
        List<InternalRow> rowsBefore = read(table);
        int[] publications = {0};
        SnapshotCommit publisher =
                new RenamingSnapshotCommit(table.snapshotManager(), Lock.empty()) {
                    @Override
                    protected boolean commitImpl(
                            String baseSnapshotUuid,
                            Snapshot snapshot,
                            String branch,
                            List<PartitionStatistics> statistics)
                            throws Exception {
                        if (++publications[0] == 1) {
                            return rejectPublication();
                        }
                        return super.commitImpl(baseSnapshotUuid, snapshot, branch, statistics);
                    }
                };

        compactManifests(withPublisher(table, publisher));

        assertThat(publications[0]).isEqualTo(2);
        assertPublishedMetadata(table, before, metadataBefore, original);
        assertThat(read(table)).containsExactlyInAnyOrderElementsOf(rowsBefore);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testLostPublicationResponsePreservesMetadata(boolean nestedFailure) throws Exception {
        FileStoreTable table = createTableWithSharedManifest();
        Snapshot before = table.snapshotManager().latestSnapshot();
        Set<String> metadataBefore = metadataNames(table);
        List<ManifestFileMeta> original = manifests(table, before);
        List<InternalRow> rowsBefore = read(table);
        SnapshotCommit publisher =
                new RenamingSnapshotCommit(table.snapshotManager(), Lock.empty()) {
                    @Override
                    protected boolean commitImpl(
                            String baseSnapshotUuid,
                            Snapshot snapshot,
                            String branch,
                            List<PartitionStatistics> statistics)
                            throws Exception {
                        assertThat(super.commitImpl(baseSnapshotUuid, snapshot, branch, statistics))
                                .isTrue();
                        throw new IOException(
                                "Injected publication response loss",
                                nestedFailure
                                        ? new SnapshotCommit.NotPublishedException(
                                                new IllegalStateException("Unrelated publication"))
                                        : null);
                    }
                };

        assertThatThrownBy(() -> compactManifests(withPublisher(table, publisher)))
                .satisfies(
                        anyCauseMatches(IOException.class, "Injected publication response loss"));

        assertPublishedMetadata(table, before, metadataBefore, original);
        assertThat(read(table)).containsExactlyInAnyOrderElementsOf(rowsBefore);
    }

    @Test
    void testRestRetryRejectionAfterPublicationPreservesMetadata() throws Exception {
        FileStoreTable table = createTableWithSharedManifest();
        Snapshot before = table.snapshotManager().latestSnapshot();
        Set<String> expectedMetadata = metadataNames(table);
        List<InternalRow> rowsBefore = read(table);
        AtomicReference<Snapshot> head = new AtomicReference<>(before);
        List<String> events = Collections.synchronizedList(new ArrayList<>());
        List<Snapshot> published = Collections.synchronizedList(new ArrayList<>());
        try (MockWebServer server = new MockWebServer();
                RenamingSnapshotCommit storage =
                        new RenamingSnapshotCommit(table.snapshotManager(), Lock.empty())) {
            server.setDispatcher(
                    new Dispatcher() {
                        @Override
                        public MockResponse dispatch(RecordedRequest request) {
                            assertThat(request.getPath()).endsWith("/commit");
                            try {
                                CommitTableRequest commit =
                                        RESTApi.fromJson(
                                                request.getBody().readUtf8(),
                                                CommitTableRequest.class);
                                if (!head.get().uuid().equals(commit.getBaseSnapshotUuid())) {
                                    // The HTTP client replays the request with its original base
                                    // UUID.
                                    assertThat(commit.getBaseSnapshotUuid())
                                            .isEqualTo(before.uuid());
                                    assertThat(commit.getSnapshot()).isEqualTo(published.get(0));
                                    events.add("rejected");
                                    return new MockResponse()
                                            .setBody(RESTApi.toJson(new CommitTableResponse(false)))
                                            .addHeader("Content-Type", "application/json");
                                }
                                assertThat(
                                                storage.commit(
                                                        commit.getBaseSnapshotUuid(),
                                                        commit.getSnapshot(),
                                                        "main",
                                                        commit.getStatistics()))
                                        .isTrue();
                                head.set(commit.getSnapshot());
                                published.add(commit.getSnapshot());
                                events.add("published");
                                if (published.size() == 1) {
                                    events.add("503");
                                    return new MockResponse().setResponseCode(503);
                                }
                                return new MockResponse()
                                        .setBody(RESTApi.toJson(new CommitTableResponse(true)))
                                        .addHeader("Content-Type", "application/json");
                            } catch (Exception e) {
                                throw new AssertionError("Failed to handle REST commit", e);
                            }
                        }
                    });
            server.start();
            Options options = new Options();
            options.set(RESTCatalogOptions.URI, server.url("/").toString());
            options.set(RESTCatalogOptions.TOKEN_PROVIDER, "bear");
            options.set(RESTCatalogOptions.TOKEN, "test-token");
            options.set(RESTTokenFileIO.DATA_TOKEN_ENABLED, false);
            options.set(RESTCatalogInternalOptions.PREFIX, "catalog");
            try (RESTCatalog remote = new RESTCatalog(CatalogContext.create(options), false)) {
                SnapshotCommit publisher =
                        new CatalogSnapshotCommit(remote, identifier(), "table-id", Lock.empty());
                compactManifests(withPublisher(table, publisher));
            }

            assertThat(events.subList(0, 3)).containsExactly("published", "503", "rejected");
            assertThat(table.snapshotManager().latestSnapshot()).isEqualTo(head.get());
            for (Snapshot snapshot : published) {
                expectedMetadata.add(snapshot.baseManifestList());
                expectedMetadata.add(snapshot.deltaManifestList());
                for (ManifestFileMeta manifest : manifests(table, snapshot)) {
                    expectedMetadata.add(manifest.fileName());
                    if (manifest.extraFiles() != null) {
                        expectedMetadata.addAll(manifest.extraFiles());
                    }
                }
                assertThat(
                                read(
                                        table.copy(
                                                Collections.singletonMap(
                                                        "scan.snapshot-id",
                                                        String.valueOf(snapshot.id())))))
                        .containsExactlyInAnyOrderElementsOf(rowsBefore);
            }
            assertThat(metadataNames(table)).isEqualTo(expectedMetadata);
            assertThat(read(table)).containsExactlyInAnyOrderElementsOf(rowsBefore);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testMismatchingReadBackPreservesPinnedSnapshot(boolean throwAfterCopy) throws Exception {
        FileStoreTable table = createTableWithSharedManifest();
        Snapshot before = table.snapshotManager().latestSnapshot();
        List<InternalRow> rowsBefore = read(table);
        AtomicReference<Snapshot> pinned = new AtomicReference<>();
        AtomicReference<SnapshotReader> pinnedReader = new AtomicReference<>();
        Path target = table.snapshotManager().snapshotPath(before.id() + 1);
        TraceableFileIO fileIO =
                new TraceableFileIO() {
                    @Override
                    public boolean rename(Path source, Path destination) throws IOException {
                        if (!destination.equals(target)) {
                            return super.rename(source, destination);
                        }
                        // The first copy becomes visible and a reader selects that snapshot.
                        writeFile(destination, readFileUtf8(source), false);
                        Snapshot published = Snapshot.fromJson(readFileUtf8(destination));
                        pinned.set(published);
                        pinnedReader.set(table.newSnapshotReader().withSnapshot(published));

                        // A competing copy replaces the same snapshot path before the first
                        // rename finishes. Its metadata is independent of the pinned snapshot.
                        Snapshot replacement =
                                new Snapshot(
                                        published.id(),
                                        before.schemaId(),
                                        before.baseManifestList(),
                                        before.baseManifestListSize(),
                                        before.deltaManifestList(),
                                        before.deltaManifestListSize(),
                                        null,
                                        null,
                                        before.indexManifest(),
                                        "replacement-writer",
                                        before.writerVersion(),
                                        Long.MAX_VALUE,
                                        Snapshot.CommitKind.COMPACT,
                                        System.currentTimeMillis(),
                                        before.totalRecordCount(),
                                        0L,
                                        null,
                                        before.watermark(),
                                        before.statistics(),
                                        before.properties(),
                                        before.nextRowId(),
                                        null,
                                        before.refreshState());
                        writeFile(destination, replacement.toJson(), true);
                        table.snapshotManager().commitLatestHint(replacement.id());
                        if (throwAfterCopy) {
                            throw new IOException("Injected source deletion failure");
                        }
                        return false;
                    }
                };
        FileStoreTable compactTable =
                FileStoreTableFactory.create(fileIO, table.location(), table.schema());
        compactManifests(
                withPublisher(
                        compactTable,
                        new RenamingSnapshotCommit(compactTable.snapshotManager(), Lock.empty())));

        Snapshot selected = pinned.get();
        assertThat(selected).isNotNull();
        assertThat(
                        Arrays.asList(
                                table.fileIO()
                                        .exists(
                                                new Path(
                                                        table.location(),
                                                        "manifest/" + selected.baseManifestList())),
                                table.fileIO()
                                        .exists(
                                                new Path(
                                                        table.location(),
                                                        "manifest/"
                                                                + selected.deltaManifestList()))))
                .containsExactly(true, true);
        List<InternalRow> pinnedRows = new ArrayList<>();
        InternalRowSerializer serializer = new InternalRowSerializer(table.rowType());
        SnapshotReader.Plan plan = pinnedReader.get().read();
        assertThat(plan.snapshot()).isEqualTo(selected);
        try (RecordReader<InternalRow> reader = table.newRead().createReader(plan)) {
            reader.forEachRemaining(row -> pinnedRows.add(serializer.copy(row)));
        }
        assertThat(pinnedRows).containsExactlyInAnyOrderElementsOf(rowsBefore);
        assertThat(read(table)).containsExactlyInAnyOrderElementsOf(rowsBefore);
    }

    @Test
    void testFalseAfterSuccessfulPublicationPreservesMetadata() throws Exception {
        FileStoreTable table = createTableWithSharedManifest();
        Snapshot before = table.snapshotManager().latestSnapshot();
        Set<String> expectedMetadata = metadataNames(table);
        List<InternalRow> rowsBefore = read(table);
        SnapshotCommit publisher =
                new RenamingSnapshotCommit(table.snapshotManager(), Lock.empty()) {
                    private boolean firstAttempt = true;

                    @Override
                    protected boolean commitImpl(
                            String baseSnapshotUuid,
                            Snapshot snapshot,
                            String branch,
                            List<PartitionStatistics> statistics)
                            throws Exception {
                        boolean success =
                                super.commitImpl(baseSnapshotUuid, snapshot, branch, statistics);
                        if (firstAttempt) {
                            firstAttempt = false;
                            assertThat(success).isTrue();
                            return false;
                        }
                        return success;
                    }
                };

        compactManifests(withPublisher(table, publisher));

        long latest = table.snapshotManager().latestSnapshotId();
        assertThat(latest).isGreaterThan(before.id());
        for (long id = before.id() + 1; id <= latest; id++) {
            Snapshot published = table.snapshotManager().snapshot(id);
            expectedMetadata.add(published.baseManifestList());
            expectedMetadata.add(published.deltaManifestList());
            for (ManifestFileMeta manifest : manifests(table, published)) {
                expectedMetadata.add(manifest.fileName());
                if (manifest.extraFiles() != null) {
                    expectedMetadata.addAll(manifest.extraFiles());
                }
            }
            assertThat(
                            read(
                                    table.copy(
                                            Collections.singletonMap(
                                                    "scan.snapshot-id", String.valueOf(id)))))
                    .containsExactlyInAnyOrderElementsOf(rowsBefore);
        }
        assertThat(metadataNames(table)).isEqualTo(expectedMetadata);
        assertThat(read(table)).containsExactlyInAnyOrderElementsOf(rowsBefore);
    }

    private void assertPublishedMetadata(
            FileStoreTable table,
            Snapshot before,
            Set<String> metadataBefore,
            List<ManifestFileMeta> original)
            throws Exception {
        Snapshot after = table.snapshotManager().latestSnapshot();
        assertThat(after.id()).isEqualTo(before.id() + 1);
        List<ManifestFileMeta> current = manifests(table, after);
        // The large third manifest is reused by the new snapshot and by historical snapshots.
        assertThat(current).contains(original.get(2));
        Set<String> expectedMetadata = new HashSet<>(metadataBefore);
        expectedMetadata.add(after.baseManifestList());
        expectedMetadata.add(after.deltaManifestList());
        for (ManifestFileMeta manifest : current) {
            expectedMetadata.add(manifest.fileName());
            if (manifest.extraFiles() != null) {
                expectedMetadata.addAll(manifest.extraFiles());
            }
        }
        assertThat(metadataNames(table)).isEqualTo(expectedMetadata);
        assertThat(manifests(table, before)).containsExactlyElementsOf(original);
    }

    private FileStoreTable createTable() throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("p", DataTypes.INT())
                        .partitionKeys("p")
                        .option("bucket", "-1")
                        .option("write-only", "true")
                        .option("manifest.merge-min-count", "100")
                        .option("manifest.target-file-size", "8 MB")
                        .build();
        catalog.createTable(identifier(), schema, false);
        FileStoreTable table = (FileStoreTable) catalog.getTable(identifier());
        write(table, GenericRow.of(1, 0));
        write(table, GenericRow.of(2, 0));
        assertThat(manifests(table, table.snapshotManager().latestSnapshot())).hasSize(2);
        return table;
    }

    private FileStoreTable createTableWithSharedManifest() throws Exception {
        FileStoreTable table = createTable();
        GenericRow[] rows = new GenericRow[16];
        for (int i = 0; i < rows.length; i++) {
            rows[i] = GenericRow.of(100 + i, i + 1);
        }
        write(table, rows);
        List<ManifestFileMeta> manifests =
                manifests(table, table.snapshotManager().latestSnapshot());
        assertThat(manifests).hasSize(3);
        long smallFileSize = Math.max(manifests.get(0).fileSize(), manifests.get(1).fileSize());
        assertThat(manifests.get(2).fileSize()).isGreaterThan(smallFileSize);
        return table.copy(
                Collections.singletonMap(
                        CoreOptions.MANIFEST_TARGET_FILE_SIZE.key(), (smallFileSize + 1) + " B"));
    }

    private List<ManifestFileMeta> manifests(FileStoreTable table, Snapshot snapshot) {
        return table.store().manifestListFactory().create().readDataManifests(snapshot);
    }

    private Set<String> metadataNames(FileStoreTable table) throws Exception {
        return Arrays.stream(table.fileIO().listStatus(new Path(table.location(), "manifest")))
                .map(status -> status.getPath().getName())
                .collect(Collectors.toSet());
    }

    private void compactManifests(FileStoreTable table) throws Exception {
        try (BatchTableCommit commit = table.newBatchWriteBuilder().newCommit()) {
            commit.compactManifests();
        }
    }

    private FileStoreTable withPublisher(FileStoreTable table, SnapshotCommit publisher) {
        CatalogEnvironment environment =
                new CatalogEnvironment(identifier(), null, null, null, null, null, false, false) {
                    @Override
                    public SnapshotCommit snapshotCommit(
                            SnapshotManager snapshotManager, CoreOptions options, String user) {
                        return publisher;
                    }
                };
        return FileStoreTableFactory.create(
                table.fileIO(), table.location(), table.schema(), environment);
    }
}
