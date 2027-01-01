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
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.serializer.InternalRowSerializer;
import org.apache.paimon.index.DataEvolutionIndexSourceMeta;
import org.apache.paimon.index.GlobalIndexMeta;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.index.pk.PrimaryKeyIndexSourceFile;
import org.apache.paimon.index.pk.PrimaryKeyIndexSourceMeta;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.manifest.IndexManifestEntry;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.TableTestBase;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.utils.JsonSerdeUtil;
import org.apache.paimon.utils.SnapshotManager;

import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.databind.node.ObjectNode;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.apache.paimon.index.HashIndexFile.HASH_INDEX;
import static org.assertj.core.api.Assertions.assertThat;

/** Unit tests for {@link TableIndexesTable}. */
public class TableIndexesTableTest extends TableTestBase {

    @Test
    public void testExecuteFilterBeforeProjection() throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("pt", DataTypes.INT())
                        .primaryKey("id", "pt")
                        .partitionKeys("pt")
                        .option("bucket", "-1")
                        .build();
        catalog.createTable(identifier("T"), schema, false);
        writeWithBucketAssigner(getTable(identifier("T")), row -> 0, GenericRow.of(1, 1));

        Table table = catalog.getTable(identifier("T$table_indexes"));
        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        int indexType = builder.indexOf("index_type");
        int partition = builder.indexOf("partition");
        Predicate filter = builder.equal(indexType, BinaryString.fromString(HASH_INDEX));
        Predicate missing = builder.contains(indexType, BinaryString.fromString("ZZZ_MISSING"));

        assertThat(readWithFilter(table, filter, partition))
                .containsExactly(GenericRow.of(BinaryString.fromString("{1}")));
        assertThat(readWithFilter(table, missing, partition)).isEmpty();
    }

    @Test
    public void testScanSnapshotIdOutput() throws Exception {
        Identifier identifier = identifier("T_DE");
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("val", DataTypes.STRING())
                        .option(CoreOptions.BUCKET.key(), "-1")
                        .option(CoreOptions.ROW_TRACKING_ENABLED.key(), "true")
                        .option(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true")
                        .build();
        catalog.createTable(identifier, schema, false);
        FileStoreTable table = getTable(identifier);

        write(
                table,
                GenericRow.of(1, BinaryString.fromString("a")),
                GenericRow.of(2, BinaryString.fromString("b")),
                GenericRow.of(3, BinaryString.fromString("c")));
        write(
                table,
                GenericRow.of(4, BinaryString.fromString("d")),
                GenericRow.of(5, BinaryString.fromString("e")),
                GenericRow.of(6, BinaryString.fromString("f")));

        byte[] deV2SourceMeta = new DataEvolutionIndexSourceMeta(2L, 0L).serialize();
        // Legacy v1 DEIX frame: magic "DEIX" + version 1 + scanSnapshotId = 1L.
        byte[] deV1SourceMeta =
                new byte[] {0x44, 0x45, 0x49, 0x58, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 1};
        // Unsupported future v3 DEIX frame.
        byte[] futureDeSourceMeta =
                new byte[] {
                    0x44, 0x45, 0x49, 0x58, 0, 0, 0, 3, 0, 0, 0, 0, 0, 0, 0, 2, 0, 0, 0, 0, 0, 0, 0,
                    0
                };
        byte[] pkSourceMeta =
                new PrimaryKeyIndexSourceMeta(1, new PrimaryKeyIndexSourceFile("data-0.parquet", 1))
                        .serialize();
        byte[] corruptDeSourceMeta = new byte[] {0x44, 0x45, 0x49, 0x58, 0, 0};

        List<IndexFileMeta> indexFiles =
                Arrays.asList(
                        new IndexFileMeta(
                                "btree",
                                "de-v2.idx",
                                128L,
                                1L,
                                new GlobalIndexMeta(0L, 0L, 0, null, null, deV2SourceMeta),
                                null),
                        new IndexFileMeta(
                                "btree",
                                "de-v1.idx",
                                128L,
                                1L,
                                new GlobalIndexMeta(1L, 1L, 0, null, null, deV1SourceMeta),
                                null),
                        new IndexFileMeta(
                                "btree",
                                "future-de.idx",
                                128L,
                                1L,
                                new GlobalIndexMeta(2L, 2L, 0, null, null, futureDeSourceMeta),
                                null),
                        new IndexFileMeta(
                                "btree",
                                "pk-source.idx",
                                128L,
                                1L,
                                new GlobalIndexMeta(3L, 3L, 0, null, null, pkSourceMeta),
                                null),
                        new IndexFileMeta(
                                "btree",
                                "corrupt-de.idx",
                                128L,
                                1L,
                                new GlobalIndexMeta(4L, 4L, 0, null, null, corruptDeSourceMeta),
                                null),
                        new IndexFileMeta(
                                "btree",
                                "no-source.idx",
                                128L,
                                1L,
                                new GlobalIndexMeta(5L, 5L, 0, null, null, null),
                                null),
                        new IndexFileMeta(
                                HASH_INDEX, "hash.idx", 16L, 1L, (GlobalIndexMeta) null, null));

        // Seed the manifest to test reading indexes with unsupported or corrupted source metadata.
        List<IndexManifestEntry> entries = new ArrayList<>();
        for (IndexFileMeta file : indexFiles) {
            entries.add(new IndexManifestEntry(FileKind.ADD, BinaryRow.EMPTY_ROW, 0, file));
        }
        String indexManifest =
                table.store().indexManifestFileFactory().create().writeWithoutRolling(entries);
        SnapshotManager snapshotManager = table.snapshotManager();
        Snapshot snapshot = snapshotManager.latestSnapshot();
        ObjectNode snapshotJson = JsonSerdeUtil.fromJson(snapshot.toJson(), ObjectNode.class);
        snapshotJson.put("indexManifest", indexManifest);
        table.fileIO()
                .overwriteFileUtf8(
                        snapshotManager.snapshotPath(snapshot.id()), snapshotJson.toString());
        snapshotManager.invalidateCache();

        Table indexesTable = catalog.getTable(identifier("T_DE$table_indexes"));
        PredicateBuilder builder = new PredicateBuilder(indexesTable.rowType());
        int fileNameIdx = builder.indexOf("file_name");
        int scanSnapshotIdIdx = builder.indexOf("scan_snapshot_id");
        assertThat(scanSnapshotIdIdx).isEqualTo(11);

        List<InternalRow> rows = read(indexesTable);
        Map<String, Long> snapshotByFile = new HashMap<>();
        for (InternalRow row : rows) {
            String fileName = row.getString(fileNameIdx).toString();
            Long scanSnapshotId =
                    row.isNullAt(scanSnapshotIdIdx) ? null : row.getLong(scanSnapshotIdIdx);
            snapshotByFile.put(fileName, scanSnapshotId);
        }

        assertThat(snapshotByFile)
                .containsEntry("de-v2.idx", 2L)
                .containsEntry("de-v1.idx", 1L)
                .containsEntry("future-de.idx", null)
                .containsEntry("pk-source.idx", null)
                .containsEntry("corrupt-de.idx", null)
                .containsEntry("no-source.idx", null)
                .containsEntry("hash.idx", null);

        // Verify filter and projection on scan_snapshot_id.
        Predicate filter = builder.greaterOrEqual(scanSnapshotIdIdx, 1L);
        List<InternalRow> filtered =
                readWithFilter(indexesTable, filter, fileNameIdx, scanSnapshotIdIdx);
        assertThat(filtered)
                .containsExactlyInAnyOrder(
                        GenericRow.of(BinaryString.fromString("de-v2.idx"), 2L),
                        GenericRow.of(BinaryString.fromString("de-v1.idx"), 1L));

        Predicate isNullFilter = builder.isNull(scanSnapshotIdIdx);
        List<InternalRow> nullRows = readWithFilter(indexesTable, isNullFilter, fileNameIdx);
        assertThat(nullRows)
                .containsExactlyInAnyOrder(
                        GenericRow.of(BinaryString.fromString("future-de.idx")),
                        GenericRow.of(BinaryString.fromString("pk-source.idx")),
                        GenericRow.of(BinaryString.fromString("corrupt-de.idx")),
                        GenericRow.of(BinaryString.fromString("no-source.idx")),
                        GenericRow.of(BinaryString.fromString("hash.idx")));
    }

    private List<InternalRow> readWithFilter(Table table, Predicate filter, int... projection)
            throws Exception {
        ReadBuilder readBuilder =
                table.newReadBuilder().withFilter(filter).withProjection(projection);
        RecordReader<InternalRow> reader =
                readBuilder.newRead().executeFilter().createReader(readBuilder.newScan().plan());
        InternalRowSerializer serializer = new InternalRowSerializer(readBuilder.readType());
        List<InternalRow> rows = new ArrayList<>();
        reader.forEachRemaining(row -> rows.add(serializer.copy(row)));
        return rows;
    }
}
