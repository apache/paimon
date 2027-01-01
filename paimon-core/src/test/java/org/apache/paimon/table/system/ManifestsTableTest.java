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

package org.apache.paimon.table.system;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.serializer.InternalRowSerializer;
import org.apache.paimon.format.FileFormat;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.manifest.ManifestFileMeta;
import org.apache.paimon.manifest.ManifestList;
import org.apache.paimon.operation.FileStoreScan;
import org.apache.paimon.options.Options;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.TableTestBase;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.TableRead;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.utils.SnapshotManager;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.apache.paimon.SnapshotTest.newSnapshotManager;
import static org.apache.paimon.utils.FileStorePathFactoryTest.createNonPartFactory;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** Unit tests for {@link ManifestsTable}. */
public class ManifestsTableTest extends TableTestBase {

    private Table table;
    private ManifestsTable manifestsTable;
    private SnapshotManager snapshotManager;
    private ManifestList manifestList;

    @BeforeEach
    public void before() throws Exception {
        Identifier identifier = identifier("T");
        Schema schema =
                Schema.newBuilder()
                        .column("pk", DataTypes.INT())
                        .column("pt", DataTypes.INT())
                        .column("col1", DataTypes.INT())
                        .partitionKeys("pt")
                        .primaryKey("pk", "pt")
                        .option(CoreOptions.CHANGELOG_PRODUCER.key(), "input")
                        .option("bucket", "1")
                        .build();
        catalog.createTable(identifier, schema, true);
        table = catalog.getTable(identifier);
        manifestsTable = (ManifestsTable) catalog.getTable(identifier("T$manifests"));

        FileIO fileIO = LocalFileIO.create();
        Path tablePath = new Path(String.format("%s/%s.db/%s", warehouse, database, "T"));
        snapshotManager = newSnapshotManager(fileIO, tablePath);

        ManifestList.Factory factory =
                new ManifestList.Factory(
                        fileIO,
                        FileFormat.fromIdentifier(CoreOptions.FILE_FORMAT_AVRO, new Options()),
                        "zstd",
                        createNonPartFactory(tablePath),
                        null);
        manifestList = factory.create();

        // snapshot 1: append
        write(table, GenericRow.of(1, 1, 1), GenericRow.of(1, 2, 1));

        // snapshot 2: append
        write(table, GenericRow.of(2, 1, 1), GenericRow.of(2, 2, 1));
    }

    @Test
    public void testReadManifestsFromLatest() throws Exception {
        List<InternalRow> expectedRow = getExpectedResult(2L);
        List<InternalRow> result = read(manifestsTable);
        assertThat(result).containsExactlyElementsOf(expectedRow);
    }

    @Test
    public void testReadManifestsFromSpecifiedSnapshot() throws Exception {
        List<InternalRow> expectedRow = getExpectedResult(1L);
        manifestsTable =
                (ManifestsTable)
                        manifestsTable.copy(
                                Collections.singletonMap(CoreOptions.SCAN_SNAPSHOT_ID.key(), "1"));
        List<InternalRow> result = read(manifestsTable);
        assertThat(result).containsExactlyElementsOf(expectedRow);
    }

    @Test
    public void testReadManifestsFromSpecifiedTagName() throws Exception {
        List<InternalRow> expectedRow = getExpectedResult(1L);
        table.createTag("tag1", 1L);
        manifestsTable =
                (ManifestsTable)
                        manifestsTable.copy(
                                Collections.singletonMap(CoreOptions.SCAN_TAG_NAME.key(), "tag1"));
        List<InternalRow> result = read(manifestsTable);
        assertThat(result).containsExactlyElementsOf(expectedRow);

        expectedRow = getExpectedResult(2L);
        table.createTag("tag2", 2L);
        manifestsTable =
                (ManifestsTable)
                        manifestsTable.copy(
                                Collections.singletonMap(CoreOptions.SCAN_TAG_NAME.key(), "tag2"));
        result = read(manifestsTable);
        assertThat(result).containsExactlyElementsOf(expectedRow);
    }

    @Test
    public void testReadManifestsFromSpecifiedTimestampMillis() throws Exception {
        write(table, GenericRow.of(3, 1, 1), GenericRow.of(3, 2, 1));
        List<InternalRow> expectedRow = getExpectedResult(3L);
        manifestsTable =
                (ManifestsTable)
                        manifestsTable.copy(
                                Collections.singletonMap(
                                        CoreOptions.SCAN_TIMESTAMP_MILLIS.key(),
                                        String.valueOf(System.currentTimeMillis())));
        List<InternalRow> result = read(manifestsTable);
        assertThat(result).containsExactlyElementsOf(expectedRow);
    }

    @Test
    public void testReadManifestsFromNotExistSnapshot() {
        manifestsTable =
                (ManifestsTable)
                        manifestsTable.copy(
                                Collections.singletonMap(CoreOptions.SCAN_SNAPSHOT_ID.key(), "3"));
        assertThrows(
                Exception.class,
                () -> read(manifestsTable),
                "Specified parameter scan.snapshot-id = 3 is not exist, you can set it in range from 1 to 2");
    }

    @Test
    public void testFilterBySchemaIdEqual() throws Exception {
        List<InternalRow> expectedRow = getExpectedResult(2L);
        List<InternalRow> result = readWithFilter(manifestsTable, schemaIdEqual(0L));
        assertThat(result).containsExactlyElementsOf(expectedRow);
    }

    @Test
    public void testFilterBySchemaIdEqualNoMatch() throws Exception {
        List<InternalRow> result = readWithFilter(manifestsTable, schemaIdEqual(999L));
        assertThat(result).isEmpty();
    }

    @Test
    public void testFilterBySchemaIdRange() throws Exception {
        PredicateBuilder builder = new PredicateBuilder(ManifestsTable.TABLE_TYPE);
        Predicate predicate =
                PredicateBuilder.and(builder.greaterOrEqual(4, 0L), builder.lessOrEqual(4, 0L));
        List<InternalRow> expectedRow = getExpectedResult(2L);
        List<InternalRow> result = readWithFilter(manifestsTable, predicate);
        assertThat(result).containsExactlyElementsOf(expectedRow);
    }

    @Test
    public void testFilterBySchemaIdGreaterThan() throws Exception {
        PredicateBuilder builder = new PredicateBuilder(ManifestsTable.TABLE_TYPE);
        List<InternalRow> result = readWithFilter(manifestsTable, builder.greaterThan(4, 0L));
        assertThat(result).isEmpty();
    }

    @Test
    public void testFilterBySchemaIdIn() throws Exception {
        PredicateBuilder builder = new PredicateBuilder(ManifestsTable.TABLE_TYPE);
        Predicate predicate = builder.in(4, Arrays.asList(0L, 1L));
        List<InternalRow> expectedRow = getExpectedResult(2L);
        List<InternalRow> result = readWithFilter(manifestsTable, predicate);
        assertThat(result).containsExactlyElementsOf(expectedRow);
    }

    @Test
    public void testFilterBySchemaIdInWithNull() throws Exception {
        PredicateBuilder builder = new PredicateBuilder(manifestsTable.rowType());
        int id = builder.indexOf("schema_id");

        assertThat(readWithFilter(manifestsTable, builder.in(id, Arrays.asList(0L, null))))
                .containsExactlyElementsOf(getExpectedResult(2L));
        assertThat(readWithFilter(manifestsTable, builder.in(id, Arrays.asList(999L, null))))
                .isEmpty();
    }

    @Test
    public void testFilterBySchemaIdInNoMatch() throws Exception {
        PredicateBuilder builder = new PredicateBuilder(ManifestsTable.TABLE_TYPE);
        Predicate predicate = builder.in(4, Arrays.asList(998L, 999L));
        List<InternalRow> result = readWithFilter(manifestsTable, predicate);
        assertThat(result).isEmpty();
    }

    @Test
    public void testExecuteFilter() throws Exception {
        PredicateBuilder builder = new PredicateBuilder(manifestsTable.rowType());
        Predicate filter =
                builder.contains(builder.indexOf("file_name"), BinaryString.fromString("ZZZ"));
        List<InternalRow> expected = getExpectedResult(2L);

        assertThat(readWithFilter(manifestsTable, filter)).containsExactlyElementsOf(expected);
        assertThat(readWithFilter(manifestsTable, filter, true)).isEmpty();
        assertThat(readWithFilter(manifestsTable, null, true)).containsExactlyElementsOf(expected);
    }

    @Test
    public void testExecuteFilterBeforeProjection() throws Exception {
        PredicateBuilder builder = new PredicateBuilder(manifestsTable.rowType());
        int fileName = builder.indexOf("file_name");
        int fileSize = builder.indexOf("file_size");
        int schemaId = builder.indexOf("schema_id");
        InternalRow expected = getExpectedResult(2L).get(0);
        Predicate filter =
                PredicateBuilder.and(
                        schemaIdEqual(0L), builder.equal(fileName, expected.getString(fileName)));

        assertThat(readWithFilter(manifestsTable, filter, true, schemaId, fileSize))
                .containsExactly(GenericRow.of(0L, expected.getLong(fileSize)));
    }

    @Test
    void testManifestCreationTimeTimestamp() throws Exception {
        Identifier identifier = identifier("T_CreationTime");
        Schema schema =
                Schema.newBuilder()
                        .column("pk", DataTypes.INT())
                        .column("pt", DataTypes.INT())
                        .column("col1", DataTypes.INT())
                        .partitionKeys("pt")
                        .primaryKey("pk", "pt")
                        .option("bucket", "1")
                        .build();
        catalog.createTable(identifier, schema, true);
        Table testTable = catalog.getTable(identifier);

        write(testTable, GenericRow.of(1, 1, 1), GenericRow.of(2, 2, 2));

        FileStoreScan scan = ((FileStoreTable) testTable).store().newScan();
        FileStoreScan.Plan plan = scan.plan();
        List<ManifestEntry> entries = plan.files();

        int creationTimesFound = 0;
        for (org.apache.paimon.manifest.ManifestEntry entry : entries) {
            if (entry.file().creationTime() != null) {
                creationTimesFound++;
                org.apache.paimon.data.Timestamp creationTime = entry.file().creationTime();
                assertThat(creationTime).isNotNull();
                long epochMillis = entry.file().creationTimeEpochMillis();
                assertThat(epochMillis).isPositive();
                long expectedEpochMillis = creationTime.getMillisecond();
                java.time.ZoneId systemZone = java.time.ZoneId.systemDefault();
                java.time.ZoneOffset offset =
                        systemZone
                                .getRules()
                                .getOffset(java.time.Instant.ofEpochMilli(expectedEpochMillis));
                expectedEpochMillis = expectedEpochMillis - (offset.getTotalSeconds() * 1000L);
                assertThat(epochMillis).isEqualTo(expectedEpochMillis);
            }
        }

        assertThat(creationTimesFound).isPositive();
    }

    private List<InternalRow> getExpectedResult(long snapshotId) {
        if (!snapshotManager.snapshotExists(snapshotId)) {
            return Collections.emptyList();
        }

        Snapshot snapshot = snapshotManager.snapshot(snapshotId);
        List<ManifestFileMeta> allManifestMeta = manifestList.readAllManifests(snapshot);

        List<InternalRow> expectedRow = new ArrayList<>();
        for (ManifestFileMeta manifestFileMeta : allManifestMeta) {
            expectedRow.add(
                    GenericRow.of(
                            BinaryString.fromString(manifestFileMeta.fileName()),
                            manifestFileMeta.fileSize(),
                            manifestFileMeta.numAddedFiles(),
                            manifestFileMeta.numDeletedFiles(),
                            manifestFileMeta.schemaId(),
                            BinaryString.fromString(
                                    String.format(
                                            "{%d}",
                                            manifestFileMeta
                                                    .partitionStats()
                                                    .minValues()
                                                    .getInt(0))),
                            BinaryString.fromString(
                                    String.format(
                                            "{%d}",
                                            manifestFileMeta
                                                    .partitionStats()
                                                    .maxValues()
                                                    .getInt(0))),
                            manifestFileMeta.minRowId(),
                            manifestFileMeta.maxRowId()));
        }
        return expectedRow;
    }

    private Predicate schemaIdEqual(long schemaId) {
        PredicateBuilder builder = new PredicateBuilder(ManifestsTable.TABLE_TYPE);
        return builder.equal(4, schemaId);
    }

    private List<InternalRow> readWithFilter(Table table, Predicate predicate) throws Exception {
        return readWithFilter(table, predicate, false);
    }

    private List<InternalRow> readWithFilter(
            Table table, Predicate predicate, boolean executeFilter, int... projection)
            throws Exception {
        ReadBuilder readBuilder = table.newReadBuilder().withFilter(predicate);
        if (projection.length > 0) {
            readBuilder.withProjection(projection);
        }
        TableRead read = readBuilder.newRead();
        if (executeFilter) {
            read = read.executeFilter();
        }
        RecordReader<InternalRow> reader = read.createReader(readBuilder.newScan().plan());
        InternalRowSerializer serializer = new InternalRowSerializer(readBuilder.readType());
        List<InternalRow> rows = new ArrayList<>();
        reader.forEachRemaining(row -> rows.add(serializer.copy(row)));
        return rows;
    }
}
