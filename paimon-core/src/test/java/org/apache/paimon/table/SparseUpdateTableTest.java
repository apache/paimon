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
import java.util.List;
import java.util.UUID;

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
    void testMergeOfInterleavedSequencesKeepsLatestValuePerColumn(boolean legacyMetadata) {
        RowType type = RowType.of(DataTypes.INT(), DataTypes.INT(), DataTypes.INT());
        UUID writer = new UUID(0L, 1L);
        KeyValue compacted =
                legacyMetadata
                        ? legacyCompactedUpdate()
                        : merge(
                                type,
                                upsert(writer, 10, 10, null, 8, 0),
                                upsert(writer, 30, null, null, 9, 1));

        InternalRow result = merge(type, upsert(writer, 20, 20, 20, 9, 0, 1), compacted).value();
        assertThat(result.getInt(0)).isEqualTo(20);
        assertThat(result.isNullAt(1)).isTrue();
        assertThat(result.getInt(2)).isEqualTo(8);
    }

    private static KeyValue legacyCompactedUpdate() {
        byte[] metadata =
                ByteBuffer.allocate(Long.BYTES + 2 * (Integer.BYTES + Long.BYTES))
                        .putLong(10)
                        .putInt(0)
                        .putLong(10)
                        .putInt(1)
                        .putLong(30)
                        .array();
        return new KeyValue()
                .replace(
                        GenericRow.of(1), 30, RowKind.INSERT, GenericRow.of(10, null, 8, metadata));
    }

    @Test
    void testCompactionKeepsTheSameWinnerWhenWritersShareASequence() {
        RowType type = RowType.of(DataTypes.INT(), DataTypes.INT(), DataTypes.INT());
        UUID firstWriter = new UUID(0L, 1L);
        UUID secondWriter = new UUID(0L, 2L);
        UUID thirdWriter = new UUID(0L, 3L);
        KeyValue first =
                merge(
                        type,
                        upsert(firstWriter, 0, 10, null, 8, 0),
                        upsert(firstWriter, 1, null, 100, 8, 1));
        KeyValue second =
                merge(
                        type,
                        upsert(secondWriter, 0, 20, null, 9, 0),
                        upsert(secondWriter, 2, null, 200, 9, 1));
        KeyValue third = upsert(thirdWriter, 3, null, 300, 10, 1);

        InternalRow previous = merge(type, first, second, third).value();
        InternalRow afterCompaction = merge(type, second, merge(type, first, third)).value();
        for (InternalRow row : Arrays.asList(previous, afterCompaction)) {
            assertThat(row.getInt(0)).isEqualTo(20);
            assertThat(row.getInt(1)).isEqualTo(300);
            assertThat(row.getInt(2)).isEqualTo(8);
        }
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
            UUID writer, long sequence, Integer a, Integer b, int fallback, int... supplied) {
        BitSet fields = new BitSet();
        for (int field : supplied) {
            fields.set(field);
        }
        return new KeyValue()
                .replace(
                        GenericRow.of(1),
                        sequence,
                        RowKind.INSERT,
                        GenericRow.of(
                                a,
                                b,
                                fallback,
                                SparseUpdateMergeFunction.writeMetadata(fields, writer)));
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
        List<List<Integer>> result = new ArrayList<>();
        try (CloseableIterator<InternalRow> rows =
                builder.newRead().createReader(builder.newScan().plan()).toCloseableIterator()) {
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
