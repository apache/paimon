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

import org.apache.paimon.KeyValue;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.disk.IOManagerImpl;
import org.apache.paimon.mergetree.compact.MergeFunction;
import org.apache.paimon.mergetree.compact.SparseUpdateMergeFunction;
import org.apache.paimon.options.CatalogOptions;
import org.apache.paimon.options.Options;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.StreamTableCommit;
import org.apache.paimon.table.sink.StreamTableWrite;
import org.apache.paimon.table.sink.StreamWriteBuilder;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.StreamTableScan;
import org.apache.paimon.table.source.TableScan;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowKind;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.CloseableIterator;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Collections;
import java.util.List;
import java.util.Random;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests sparse upserts through the primary-key table write and read APIs. */
class SparseUpdateTableTest {

    @TempDir Path warehouse;

    @ParameterizedTest
    @CsvSource({"orc,false", "parquet,false", "parquet,true"})
    void testOmittedColumnsAndExplicitNullsThroughCompaction(String format, boolean deletionVectors)
            throws Exception {
        Identifier id = Identifier.create("db", "t");
        try (Catalog catalog = createCatalog();
                IOManager ioManager = new IOManagerImpl(warehouse.toString())) {
            catalog.createTable(id, schema(format, deletionVectors).build(), false);
            Table table = catalog.getTable(id);
            BatchWriteBuilder builder = table.newBatchWriteBuilder();
            try (BatchTableWrite write = builder.newWrite();
                    BatchTableCommit commit = builder.newCommit()) {
                write.withIOManager(ioManager);
                write.write(GenericRow.of(1, 10, 99, 88));
                commit.commit(write.prepareCommit());
            }

            StreamWriteBuilder stream = table.newStreamWriteBuilder();
            try (StreamTableWrite write = stream.newWrite();
                    StreamTableCommit commit = stream.newCommit()) {
                write.withIOManager(ioManager);
                write.withWriteType(table.rowType().project(Arrays.asList("a", "id")));
                write.write(GenericRow.ofKind(RowKind.UPDATE_AFTER, 11, 1));
                write.write(GenericRow.of(21, 2));
                write.write(GenericRow.of(41, 4));

                write.withWriteType(table.rowType().project(Arrays.asList("id", "b")));
                write.write(GenericRow.of(2, null));
                write.write(GenericRow.of(3, null));
                commit.commit(0, write.prepareCommit(true, 0));

                assertThat(read(table.newReadBuilder()))
                        .containsExactlyInAnyOrder(
                                Arrays.asList(1, 11, 99, 88),
                                Arrays.asList(2, 21, null, 8),
                                Arrays.asList(3, null, null, 8),
                                Arrays.asList(4, 41, 7, 8));
                PredicateBuilder predicates = new PredicateBuilder(table.rowType());
                assertThat(
                                read(
                                        table.newReadBuilder()
                                                .withFilter(
                                                        PredicateBuilder.and(
                                                                predicates.equal(1, 11),
                                                                predicates.equal(2, 99)))))
                        .contains(Arrays.asList(1, 11, 99, 88));

                write.compact(BinaryRow.EMPTY_ROW, 0, true);
                commit.commit(1, write.prepareCommit(true, 1));
            }

            assertThat(read(table.newReadBuilder()))
                    .containsExactlyInAnyOrder(
                            Arrays.asList(1, 11, 99, 88),
                            Arrays.asList(2, 21, null, 8),
                            Arrays.asList(3, null, null, 8),
                            Arrays.asList(4, 41, 7, 8));
            assertThat(
                            read(
                                    table.newReadBuilder()
                                            .withReadType(
                                                    table.rowType()
                                                            .project(Arrays.asList("b", "id")))))
                    .containsExactlyInAnyOrder(
                            Arrays.asList(99, 1),
                            Arrays.asList(null, 2),
                            Arrays.asList(null, 3),
                            Arrays.asList(7, 4));

            catalog.alterTable(
                    id, SchemaChange.updateColumnDefaultValue(new String[] {"b"}, "70"), false);
            table = catalog.getTable(id);
            builder = table.newBatchWriteBuilder();
            try (BatchTableWrite write =
                            builder.newWrite()
                                    .withWriteType(
                                            table.rowType().project(Arrays.asList("id", "a")));
                    BatchTableCommit commit = builder.newCommit()) {
                write.withIOManager(ioManager);
                write.write(GenericRow.of(2, 22));
                write.write(GenericRow.of(4, 42));
                write.write(GenericRow.of(5, 51));
                commit.commit(write.prepareCommit());
            }
            assertThat(read(table.newReadBuilder()))
                    .containsExactlyInAnyOrder(
                            Arrays.asList(1, 11, 99, 88),
                            Arrays.asList(2, 22, null, 8),
                            Arrays.asList(3, null, null, 8),
                            Arrays.asList(4, 42, 7, 8),
                            Arrays.asList(5, 51, 70, 8));
        }
    }

    @Test
    void testFilterMatchesMergedColumnsInUncompactedDeletionVectorFiles() throws Exception {
        Identifier id = Identifier.create("db", "t");
        try (Catalog catalog = createCatalog()) {
            catalog.createTable(
                    id,
                    schema("parquet", true)
                            .option("write-only", "true")
                            .option("deletion-vectors.merge-on-read", "true")
                            .build(),
                    false);
            Table table = catalog.getTable(id);
            BatchWriteBuilder builder = table.newBatchWriteBuilder();
            try (BatchTableWrite write = builder.newWrite();
                    BatchTableCommit commit = builder.newCommit()) {
                write.write(GenericRow.of(1, 10, 99, 88));
                commit.commit(write.prepareCommit());
            }

            builder = table.newBatchWriteBuilder();
            try (BatchTableWrite write = builder.newWrite();
                    BatchTableCommit commit = builder.newCommit()) {
                write.withWriteType(table.rowType().project(Arrays.asList("id", "a")));
                write.write(GenericRow.of(1, 11));
                commit.commit(write.prepareCommit());
            }

            PredicateBuilder predicates = new PredicateBuilder(table.rowType());
            assertThat(
                            read(
                                    table.newReadBuilder()
                                            .withFilter(
                                                    PredicateBuilder.and(
                                                            predicates.equal(1, 11),
                                                            predicates.equal(2, 99)))))
                    .containsExactly(Arrays.asList(1, 11, 99, 88));
            assertThat(read(table.newReadBuilder().withShard(0, 32)))
                    .containsExactly(Arrays.asList(1, 11, 99, 88));
            assertThat(read(table.newReadBuilder().withShard(1, 32))).isEmpty();
        }
    }

    @ParameterizedTest
    @CsvSource({"none,false", "input,false", "lookup,true", "full-compaction,true"})
    void testStreamingChangesRequireCompleteChangelog(String producer, boolean completeChangelog)
            throws Exception {
        Identifier id = Identifier.create("db", "t");
        try (Catalog catalog = createCatalog();
                IOManager ioManager = new IOManagerImpl(warehouse.toString())) {
            Schema.Builder schema = schema("parquet", false).option("changelog-producer", producer);
            if (producer.equals("input")) {
                // Replay historical input changelog with lookup without changing the data layout.
                schema.option("force-lookup", "true");
            }
            catalog.createTable(id, schema.build(), false);
            Table table = catalog.getTable(id);
            ReadBuilder reader = table.newReadBuilder();
            StreamTableScan scan = reader.newStreamScan();
            StreamWriteBuilder builder = table.newStreamWriteBuilder();
            try (StreamTableWrite write = builder.newWrite();
                    StreamTableCommit commit = builder.newCommit()) {
                write.withIOManager(ioManager);
                write.write(GenericRow.of(1, 10, 99, 88));
                if (producer.equals("full-compaction")) {
                    write.compact(BinaryRow.EMPTY_ROW, 0, true);
                }
                commit.commit(0, write.prepareCommit(true, 0));
                assertThat(read(reader, scan.plan())).containsExactly(Arrays.asList(1, 10, 99, 88));
                long before = table.latestSnapshot().get().id();

                write.withWriteType(table.rowType().project(Arrays.asList("id", "a")));
                write.write(GenericRow.of(1, 11));
                if (producer.equals("full-compaction")) {
                    write.compact(BinaryRow.EMPTY_ROW, 0, true);
                }
                commit.commit(1, write.prepareCommit(true, 1));

                TableScan.Plan changes = scan.plan();
                if (completeChangelog) {
                    assertThat(read(reader, changes))
                            .containsExactly(
                                    Arrays.asList(1, 10, 99, 88), Arrays.asList(1, 11, 99, 88));
                } else {
                    assertThatThrownBy(() -> read(reader, changes))
                            .isInstanceOf(UnsupportedOperationException.class)
                            .hasMessageContaining("Sparse update incremental reads require");
                }
                assertThat(read(reader)).containsExactly(Arrays.asList(1, 11, 99, 88));
                if (producer.equals("lookup")) {
                    Options delta = new Options();
                    delta.set(
                            "incremental-between",
                            before + "," + table.latestSnapshot().get().id());
                    delta.set("incremental-between-scan-mode", "delta");
                    assertThatThrownBy(
                                    () ->
                                            table.copy(delta.toMap())
                                                    .newReadBuilder()
                                                    .newScan()
                                                    .plan())
                            .isInstanceOf(UnsupportedOperationException.class)
                            .hasMessageContaining("Sparse update incremental reads require");
                    delta.set("incremental-between-scan-mode", "changelog");
                    assertThat(read(table.copy(delta.toMap()).newReadBuilder()))
                            .containsExactly(
                                    Arrays.asList(1, 10, 99, 88), Arrays.asList(1, 11, 99, 88));
                } else if (producer.equals("input")) {
                    ReadBuilder lookupReader =
                            table.copy(Collections.singletonMap("changelog-producer", "lookup"))
                                    .newReadBuilder();
                    StreamTableScan replay = lookupReader.newStreamScan();
                    replay.restore(before + 1);
                    assertThatThrownBy(() -> read(lookupReader, replay.plan()))
                            .isInstanceOf(UnsupportedOperationException.class)
                            .hasMessageContaining("Sparse update incremental reads require");
                } else if (producer.equals("none")) {
                    ReadBuilder latestDelta =
                            table.copy(Collections.singletonMap("scan.mode", "latest-delta"))
                                    .newReadBuilder();
                    assertThatThrownBy(() -> latestDelta.newScan().plan())
                            .isInstanceOf(UnsupportedOperationException.class)
                            .hasMessageContaining("Sparse update incremental reads require");
                    ReadBuilder fileMonitor =
                            table.copy(Collections.singletonMap("stream-scan-mode", "file-monitor"))
                                    .newReadBuilder();
                    StreamTableScan fileScan = fileMonitor.newStreamScan();
                    fileScan.restore(before + 1);
                    assertThatThrownBy(() -> read(fileMonitor, fileScan.plan()))
                            .isInstanceOf(UnsupportedOperationException.class)
                            .hasMessageContaining("reading file changes as rows");
                }
                Options diff = new Options();
                diff.set("incremental-between", before + "," + table.latestSnapshot().get().id());
                diff.set("incremental-between-scan-mode", "diff");
                assertThatThrownBy(() -> table.copy(diff.toMap()).newReadBuilder().newScan().plan())
                        .isInstanceOf(UnsupportedOperationException.class)
                        .hasMessageContaining("Sparse update does not support snapshot diff reads");
            }
        }
    }

    @Test
    void testLookupCompactionModeCannotChangeAfterWriting() throws Exception {
        Identifier id = Identifier.create("db", "t");
        try (Catalog catalog = createCatalog()) {
            catalog.createTable(id, schema("parquet", false).build(), false);
            Table table = catalog.getTable(id);
            BatchWriteBuilder builder = table.newBatchWriteBuilder();
            try (BatchTableWrite write = builder.newWrite();
                    BatchTableCommit commit = builder.newCommit()) {
                write.write(GenericRow.of(1, 10, 99, 88));
                commit.commit(write.prepareCommit());
            }

            assertThatThrownBy(
                            () ->
                                    table.copy(
                                            Collections.singletonMap(
                                                    "changelog-producer", "lookup")))
                    .isInstanceOf(UnsupportedOperationException.class)
                    .hasMessageContaining("Cannot change the lookup compaction mode");
            assertThatThrownBy(
                            () ->
                                    catalog.alterTable(
                                            id,
                                            Collections.singletonList(
                                                    SchemaChange.setOption(
                                                            "changelog-producer", "lookup")),
                                            false))
                    .isInstanceOf(UnsupportedOperationException.class)
                    .hasMessageContaining("Cannot change the lookup compaction mode");
            assertThat(read(catalog.getTable(id).newReadBuilder()))
                    .containsExactly(Arrays.asList(1, 10, 99, 88));
        }
    }

    @Test
    void testFullCompactionWithForceLookupKeepsValuesAcrossLevels() throws Exception {
        Identifier id = Identifier.create("db", "t");
        try (Catalog catalog = createCatalog();
                IOManager ioManager = new IOManagerImpl(warehouse.toString())) {
            catalog.createTable(
                    id,
                    schema("parquet", false)
                            .option("num-levels", "3")
                            .option("num-sorted-run.compaction-trigger", "2")
                            .option("compaction.size-ratio", "10")
                            .option("force-lookup", "true")
                            .option("changelog-producer", "full-compaction")
                            .build(),
                    false);
            Table table = catalog.getTable(id);
            StreamWriteBuilder builder = table.newStreamWriteBuilder();
            try (StreamTableWrite write = builder.newWrite();
                    StreamTableCommit commit = builder.newCommit()) {
                write.withIOManager(ioManager);
                Random random = new Random(5);
                for (int i = 0; i < 10_000; i++) {
                    write.write(
                            GenericRow.of(i, random.nextInt(), i == 1 ? 99 : random.nextInt(), 88));
                }
                write.compact(BinaryRow.EMPTY_ROW, 0, true);
                commit.commit(0, write.prepareCommit(true, 0));

                write.withWriteType(table.rowType().project(Arrays.asList("id", "a")));
                for (int checkpoint = 1; checkpoint <= 2; checkpoint++) {
                    write.write(GenericRow.of(1, 10 + checkpoint));
                    commit.commit(checkpoint, write.prepareCommit(true, checkpoint));
                }
            }

            assertThat(read(table.newReadBuilder()))
                    .filteredOn(row -> row.get(0) == 1)
                    .containsExactly(Arrays.asList(1, 12, 99, 88));
        }
    }

    @Test
    void testPointQueriesAreRejected() throws Exception {
        Identifier id = Identifier.create("db", "t");
        try (Catalog catalog = createCatalog()) {
            catalog.createTable(id, schema("parquet", false).build(), false);
            FileStoreTable table = (FileStoreTable) catalog.getTable(id);

            assertThatThrownBy(table::newLocalTableQuery)
                    .isInstanceOf(UnsupportedOperationException.class)
                    .hasMessageContaining("Point queries do not support");
        }
    }

    @Test
    void testRecordLevelExpirationIsRejected() throws Exception {
        Identifier id = Identifier.create("db", "t");
        try (Catalog catalog = createCatalog()) {
            Schema schema =
                    schema("parquet", false)
                            .column("ts", DataTypes.BIGINT(), null, "1")
                            .option("record-level.expire-time", "1 d")
                            .option("record-level.time-field", "ts")
                            .build();
            assertThatThrownBy(() -> catalog.createTable(id, schema, false))
                    .hasMessageContaining("Sparse update does not support record-level expiration");
        }
    }

    @Test
    void testExplicitNullOnRequiredColumnIsRejected() throws Exception {
        Identifier id = Identifier.create("db", "t");
        try (Catalog catalog = createCatalog()) {
            catalog.createTable(id, schema("parquet", false).build(), false);
            Table table = catalog.getTable(id);
            try (BatchTableWrite write = table.newBatchWriteBuilder().newWrite()) {
                assertThatThrownBy(
                                () ->
                                        write.withWriteType(
                                                table.rowType().project(Arrays.asList("a", "b"))))
                        .hasMessageContaining("must contain the key");
                write.withWriteType(table.rowType().project(Arrays.asList("id", "c")));
                assertThatThrownBy(() -> write.write(GenericRow.of(1, null)))
                        .hasMessageContaining("Cannot write null to non-null column(c)");
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void testMergeOfInterleavedSequencesKeepsLatestValuePerColumn(boolean draftMetadata) {
        RowType type = RowType.of(DataTypes.INT(), DataTypes.INT(), DataTypes.INT());
        KeyValue compacted =
                draftMetadata
                        ? draftCompactedUpdate()
                        : merge(type, upsert(10, 10, null, 8, 0), upsert(30, null, null, 9, 1));
        KeyValue update = draftMetadata ? draftRawUpdate() : upsert(20, 20, 20, 9, 0, 1);

        InternalRow result = merge(type, update, compacted).value();
        assertThat(result.getInt(0)).isEqualTo(20);
        assertThat(result.isNullAt(1)).isTrue();
        assertThat(result.getInt(2)).isEqualTo(8);
    }

    private static KeyValue draftCompactedUpdate() {
        ByteBuffer metadata =
                ByteBuffer.allocate(4 * Long.BYTES + 2 * (Integer.BYTES + 3 * Long.BYTES));
        metadata.putLong(-3L);
        putDraftVersion(metadata, 10);
        putDraftVersion(metadata.putInt(0), 10);
        putDraftVersion(metadata.putInt(1), 30);
        return upsertWithMetadata(30, 10, null, 8, metadata.array());
    }

    private static KeyValue draftRawUpdate() {
        byte[] metadata =
                ByteBuffer.allocate(3 * Long.BYTES + 1)
                        .putLong(-2L)
                        .putLong(7L)
                        .putLong(11L)
                        .put((byte) 0b11)
                        .array();
        return upsertWithMetadata(20, 20, 20, 9, metadata);
    }

    private static void putDraftVersion(ByteBuffer metadata, long sequence) {
        metadata.putLong(sequence).putLong(7L).putLong(11L);
    }

    private static KeyValue merge(RowType type, KeyValue... inputs) {
        MergeFunction<KeyValue> merge = SparseUpdateMergeFunction.factory(type).create();
        merge.reset();
        for (KeyValue input : inputs) {
            merge.add(input);
        }
        return merge.getResult();
    }

    private static KeyValue upsert(
            long sequence, Integer a, Integer b, int fallback, int... supplied) {
        BitSet fields = new BitSet();
        for (int field : supplied) {
            fields.set(field);
        }
        return upsertWithMetadata(
                sequence, a, b, fallback, SparseUpdateMergeFunction.writeMetadata(fields));
    }

    private static KeyValue upsertWithMetadata(
            long sequence, Integer a, Integer b, int fallback, byte[] metadata) {
        return new KeyValue()
                .replace(
                        GenericRow.of(1),
                        sequence,
                        RowKind.INSERT,
                        GenericRow.of(a, b, fallback, metadata));
    }

    private static Schema.Builder schema(String format, boolean deletionVectors) {
        return Schema.newBuilder()
                .column("id", DataTypes.INT().notNull())
                .column("a", DataTypes.INT())
                .column("b", DataTypes.INT(), null, "7")
                .column("c", DataTypes.INT().notNull(), null, "8")
                .primaryKey("id")
                .option("merge-engine", "sparse-update")
                .option("bucket", "1")
                .option("file.format", format)
                .option("deletion-vectors.enabled", Boolean.toString(deletionVectors))
                .option("num-sorted-run.compaction-trigger", "10");
    }

    private Catalog createCatalog() throws Exception {
        Options options = new Options();
        options.set(CatalogOptions.WAREHOUSE, warehouse.toUri().toString());
        Catalog catalog = CatalogFactory.createCatalog(CatalogContext.create(options));
        catalog.createDatabase("db", false);
        return catalog;
    }

    private static List<List<Integer>> read(ReadBuilder builder) throws Exception {
        return read(builder, builder.newScan().plan());
    }

    private static List<List<Integer>> read(ReadBuilder builder, TableScan.Plan plan)
            throws Exception {
        List<List<Integer>> result = new ArrayList<>();
        try (CloseableIterator<InternalRow> rows =
                builder.newRead().createReader(plan).toCloseableIterator()) {
            while (rows.hasNext()) {
                InternalRow row = rows.next();
                List<Integer> fields = new ArrayList<>();
                for (int i = 0; i < row.getFieldCount(); i++) {
                    fields.add(row.isNullAt(i) ? null : row.getInt(i));
                }
                result.add(fields);
            }
        }
        return result;
    }
}
