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

package org.apache.paimon.spark.procedure;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.serializer.InternalSerializers;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.manifest.FileEntry.ReusableIdentifier;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.manifest.ManifestAvroWriter;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.manifest.ManifestEntrySerializer;
import org.apache.paimon.manifest.ManifestFile;
import org.apache.paimon.manifest.ManifestFileMeta;
import org.apache.paimon.manifest.ManifestFileMetaSerializer;
import org.apache.paimon.manifest.ProjectedManifestEntry;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.FileSystemSchemaManager;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.stats.SimpleStats;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.utils.CloseableIterator;
import org.apache.paimon.utils.Pair;

import org.apache.spark.sql.Row;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Resource, compatibility and failure regressions for distributed manifest merging. */
class DistributedManifestMergerFailureTest {
    @TempDir java.nio.file.Path temp;

    @Test
    void skipsCleanManifestsBeforeAccessingSpark() {
        FileStoreTable table = mock(FileStoreTable.class);
        when(table.bucketMode()).thenReturn(BucketMode.HASH_FIXED);
        when(table.coreOptions()).thenReturn(new CoreOptions(new Options()));
        long targetSize = table.coreOptions().manifestTargetSize().getBytes();
        List<ManifestFileMeta> small = Collections.singletonList(cleanManifest("m", 1));
        List<ManifestFileMeta> full =
                Arrays.asList(cleanManifest("a", targetSize), cleanManifest("b", targetSize + 1));
        assertThat(DistributedManifestMerger.merge(null, table, small, 8)).isSameAs(small);
        assertThat(DistributedManifestMerger.merge(null, table, full, 8)).isSameAs(full);
        assertThat(DistributedManifestMerger.merge(null, table, Collections.emptyList(), 8))
                .isEmpty();
    }

    private ManifestFileMeta cleanManifest(String name, long size) {
        return new ManifestFileMeta(
                name,
                size,
                1,
                0,
                SimpleStats.EMPTY_STATS,
                0,
                0,
                0,
                0,
                0,
                null,
                null,
                2,
                Collections.emptyList());
    }

    @Test
    void preservesNullableCreationTimeAndOmitsDeletePayload() throws Exception {
        ProjectedManifestEntry entry = nullableEntry(FileKind.ADD);
        Row add =
                DistributedManifestMerger.toShuffleRow(
                        entry,
                        InternalSerializers.create(ManifestEntry.MANIFEST_ROW_TYPE),
                        new ReusableIdentifier(),
                        0,
                        0);
        FileStoreTable table = table(new LocalFileIO());
        ManifestFile file = table.store().manifestFileFactory().create();
        List<byte[]> outputs =
                DistributedManifestMerger.mergeEntries(
                        Collections.singletonList(add).iterator(), file.createAvroWriter());
        ManifestFileMeta meta =
                new ManifestFileMetaSerializer().deserializeFromBytes(outputs.get(0));
        try (CloseableIterator<ProjectedManifestEntry> rows =
                file.scan(meta.fileName(), ProjectedManifestEntry.fullProjection())) {
            assertThat(
                            rows.next()
                                    .fullRow()
                                    .getRow(5, DataFileMeta.SCHEMA.getFieldCount())
                                    .isNullAt(12))
                    .isTrue();
        }
        Row delete =
                DistributedManifestMerger.toShuffleRow(
                        nullableEntry(FileKind.DELETE),
                        InternalSerializers.create(ManifestEntry.MANIFEST_ROW_TYPE),
                        new ReusableIdentifier(),
                        0,
                        0);
        assertThat(add.isNullAt(0)).isTrue();
        assertThat(delete.isNullAt(2)).isTrue();
        assertThat(
                        DistributedManifestMerger.mergeEntries(
                                Arrays.asList(delete, add).iterator(), file.createAvroWriter()))
                .isEmpty();
    }

    @Test
    void closesEachReaderBeforeOpeningTheNextAndClosesOnCancellation() throws Exception {
        ManifestFile file = mock(ManifestFile.class);
        AtomicInteger active = new AtomicInteger();
        AtomicInteger closed = new AtomicInteger();
        when(file.scan(anyString(), any()))
                .thenAnswer(
                        invocation -> {
                            assertThat(active.getAndIncrement()).isZero();
                            Iterator<ProjectedManifestEntry> rows =
                                    Collections.singletonList(nullableEntry(FileKind.ADD))
                                            .iterator();
                            return new CloseableIterator<ProjectedManifestEntry>() {
                                @Override
                                public boolean hasNext() {
                                    return rows.hasNext();
                                }

                                @Override
                                public ProjectedManifestEntry next() {
                                    return rows.next();
                                }

                                @Override
                                public void close() {
                                    active.decrementAndGet();
                                    closed.incrementAndGet();
                                }
                            };
                        });
        ManifestFileMeta meta = cleanManifest("m", 1);
        Pair<Integer, byte[]> description =
                Pair.of(0, new ManifestFileMetaSerializer().serializeToBytes(meta));
        try (DistributedManifestMerger.ManifestReadIterator iterator =
                new DistributedManifestMerger.ManifestReadIterator(
                        Collections.nCopies(1024, description).iterator(), file)) {
            int count = 0;
            while (iterator.hasNext()) {
                iterator.next();
                count++;
            }
            assertThat(count).isEqualTo(1024);
            assertThat(active).hasValue(0);
            assertThat(closed).hasValue(1024);
        }
        DistributedManifestMerger.ManifestReadIterator cancelled =
                new DistributedManifestMerger.ManifestReadIterator(
                        Collections.nCopies(2, description).iterator(), file);
        cancelled.next();
        assertThat(active).hasValue(1);
        cancelled.close();
        cancelled.close();
        assertThat(cancelled.hasNext()).isFalse();
        assertThat(active).hasValue(0);
        assertThat(closed).hasValue(1025);
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void abortsOnErrorAndPreservesCleanupFailure(boolean failCleanup) throws Exception {
        LocalFileIO io = spy(new LocalFileIO());
        FileStoreTable table = table(io);
        ManifestFile file = table.store().manifestFileFactory().create();
        Row row =
                DistributedManifestMerger.toShuffleRow(
                        nullableEntry(FileKind.ADD),
                        InternalSerializers.create(ManifestEntry.MANIFEST_ROW_TYPE),
                        new ReusableIdentifier(),
                        0,
                        0);
        OutOfMemoryError failure = new OutOfMemoryError("Injected failure while reading shuffle");
        RuntimeException cleanup = new RuntimeException("Injected cleanup failure");
        if (failCleanup) {
            doThrow(cleanup).when(io).deleteQuietly(any(Path.class));
        }
        Iterator<Row> records =
                new Iterator<Row>() {
                    private boolean first = true;

                    @Override
                    public boolean hasNext() {
                        if (!first) {
                            throw failure;
                        }
                        return true;
                    }

                    @Override
                    public Row next() {
                        first = false;
                        return row;
                    }
                };
        ManifestAvroWriter writer = file.createAvroWriter();
        assertThatThrownBy(() -> DistributedManifestMerger.mergeEntries(records, writer))
                .isSameAs(failure);
        if (failCleanup) {
            assertThat(failure.getSuppressed()).contains(cleanup);
        } else {
            assertThat(io.listStatus(new Path(table.location(), "manifest"))).isEmpty();
        }
        verify(io, atLeastOnce()).deleteQuietly(any(Path.class));
    }

    private FileStoreTable table(LocalFileIO io) throws Exception {
        Path path = new Path(temp.toUri());
        new FileSystemSchemaManager(io, path)
                .createTable(
                        Schema.newBuilder()
                                .column("p", DataTypes.INT())
                                .partitionKeys("p")
                                .option("bucket", "-1")
                                .build());
        return FileStoreTableFactory.create(io, path);
    }

    private ProjectedManifestEntry nullableEntry(FileKind kind) {
        GenericRow row =
                (GenericRow)
                        new ManifestEntrySerializer()
                                .toRow(entry(0, 0, "f.avro", Collections.emptyList(), null, null));
        ((GenericRow) row.getRow(5, DataFileMeta.SCHEMA.getFieldCount())).setField(12, null);
        row.setField(1, kind.toByteValue());
        return ProjectedManifestEntry.fullProjection().createEntry().replace(row);
    }

    private ManifestEntry entry(
            int partition,
            int bucket,
            String name,
            java.util.List<String> extras,
            byte[] index,
            String external) {
        BinaryRow row = new BinaryRow(1);
        org.apache.paimon.data.BinaryRowWriter writer =
                new org.apache.paimon.data.BinaryRowWriter(row);
        writer.writeInt(0, partition);
        writer.complete();
        DataFileMeta file =
                DataFileMeta.forAppend(
                        name,
                        1,
                        1,
                        SimpleStats.EMPTY_STATS,
                        0,
                        0,
                        0,
                        extras,
                        index,
                        null,
                        null,
                        external,
                        null,
                        null);
        return ManifestEntry.create(FileKind.ADD, row, bucket, 2, file);
    }
}
