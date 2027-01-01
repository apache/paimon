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
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.data.serializer.InternalMapSerializer;
import org.apache.paimon.data.serializer.InternalRowSerializer;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.manifest.ManifestCommittable;
import org.apache.paimon.options.ExpireConfig;
import org.apache.paimon.predicate.CompoundPredicate;
import org.apache.paimon.predicate.FieldRef;
import org.apache.paimon.predicate.LowerTransform;
import org.apache.paimon.predicate.Or;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.FileSystemSchemaManager;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaUtils;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.TableTestBase;
import org.apache.paimon.table.sink.TableCommitImpl;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.TableRead;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.utils.SnapshotManager;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.apache.paimon.SnapshotTest.newSnapshotManager;
import static org.apache.paimon.catalog.Identifier.SYSTEM_TABLE_SPLITTER;
import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link SnapshotsTable}. */
public class SnapshotsTableTest extends TableTestBase {
    private static final String tableName = "MyTable";

    private SnapshotsTable snapshotsTable;
    private SnapshotManager snapshotManager;

    @BeforeEach
    public void before() throws Exception {
        FileIO fileIO = LocalFileIO.create();
        Path tablePath = new Path(String.format("%s/%s.db/%s", warehouse, database, tableName));
        Schema schema =
                Schema.newBuilder()
                        .column("pk", DataTypes.INT())
                        .column("pt", DataTypes.INT())
                        .column("col1", DataTypes.INT())
                        .partitionKeys("pt")
                        .primaryKey("pk", "pt")
                        .option(CoreOptions.CHANGELOG_PRODUCER.key(), "input")
                        .option(CoreOptions.BUCKET.key(), "2")
                        .build();
        snapshotManager = newSnapshotManager(fileIO, tablePath);
        TableSchema tableSchema =
                SchemaUtils.forceCommit(new FileSystemSchemaManager(fileIO, tablePath), schema);
        FileStoreTable table =
                FileStoreTableFactory.create(LocalFileIO.create(), tablePath, tableSchema);

        Identifier filesTableId =
                identifier(tableName + SYSTEM_TABLE_SPLITTER + SnapshotsTable.SNAPSHOTS);
        snapshotsTable = (SnapshotsTable) catalog.getTable(filesTableId);

        // snapshot 1: append
        write(table, GenericRow.of(1, 1, 1), GenericRow.of(1, 2, 5));

        // snapshot 2: append
        write(table, GenericRow.of(2, 1, 3), GenericRow.of(2, 2, 4));
    }

    @Test
    public void testReadSnapshotsFromLatest() throws Exception {
        List<InternalRow> expectedRow = getExpectedResult(new long[] {1, 2});
        List<InternalRow> result = read(snapshotsTable);
        assertThat(result).containsExactlyInAnyOrderElementsOf(expectedRow);
    }

    @Test
    public void testSnapshotExpiresDuringScan() throws Exception {
        ReadBuilder builder = snapshotsTable.newReadBuilder();
        List<Long> ids = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                builder.newRead().createReader(builder.newScan().plan().splits().get(0))) {
            // Expire the first snapshot after the reader has determined the range.
            snapshotManager.deleteSnapshot(1L);
            reader.forEachRemaining(row -> ids.add(row.getLong(0)));
        }
        assertThat(ids).containsExactly(2L);
    }

    @Test
    public void testReadSnapshotProperties() throws Exception {
        ManifestCommittable committable = new ManifestCommittable(0);
        committable.addProperty("source.batch-id", "42");
        committable.addProperty("empty", "");
        committable.addProperty("nullable", null);
        FileStoreTable table = (FileStoreTable) catalog.getTable(identifier(tableName));
        try (TableCommitImpl commit = table.newCommit(commitUser).ignoreEmptyCommit(false)) {
            commit.commit(committable);
        }

        int propertiesIndex = snapshotsTable.rowType().getFieldIndex("properties");
        Map<BinaryString, BinaryString> expected = new HashMap<>();
        expected.put(BinaryString.fromString("source.batch-id"), BinaryString.fromString("42"));
        expected.put(BinaryString.fromString("empty"), BinaryString.fromString(""));
        expected.put(BinaryString.fromString("nullable"), null);

        List<InternalRow> rows = read(snapshotsTable);
        assertThat(rows).hasSize(3);
        assertThat(rows.get(0).isNullAt(propertiesIndex)).isTrue();
        assertThat(rows.get(1).isNullAt(propertiesIndex)).isTrue();
        assertThat(
                        InternalMapSerializer.convertToJavaMap(
                                rows.get(2).getMap(propertiesIndex),
                                DataTypes.STRING(),
                                DataTypes.STRING()))
                .isEqualTo(expected);

        rows = read(snapshotsTable, new int[] {propertiesIndex, 0});
        assertThat(rows).hasSize(3);
        assertThat(rows.get(0).isNullAt(0)).isTrue();
        assertThat(rows.get(1).isNullAt(0)).isTrue();
        assertThat(rows.get(2).getLong(1)).isEqualTo(3L);
        assertThat(
                        InternalMapSerializer.convertToJavaMap(
                                rows.get(2).getMap(0), DataTypes.STRING(), DataTypes.STRING()))
                .isEqualTo(expected);
    }

    @Test
    public void testReadSnapshotsWithInFilterContainingUnknownId() throws Exception {
        PredicateBuilder builder = new PredicateBuilder(snapshotsTable.rowType());
        Predicate predicate =
                builder.in(
                        snapshotsTable.rowType().getFieldNames().indexOf("snapshot_id"),
                        Arrays.asList(1L, 99L));

        ReadBuilder readBuilder = snapshotsTable.newReadBuilder().withFilter(predicate);
        List<InternalRow> result = new ArrayList<>();
        InternalRowSerializer serializer = new InternalRowSerializer(snapshotsTable.rowType());
        readBuilder
                .newRead()
                .createReader(readBuilder.newScan().plan())
                .forEachRemaining(row -> result.add(serializer.copy(row)));

        assertThat(result).containsExactlyInAnyOrderElementsOf(getExpectedResult(new long[] {1}));
    }

    @Test
    public void testInFilterWithNull() throws Exception {
        PredicateBuilder builder = new PredicateBuilder(snapshotsTable.rowType());
        int id = builder.indexOf("snapshot_id");

        assertThat(readWithFilter(builder.in(id, Arrays.asList(1L, null))))
                .containsExactlyElementsOf(getExpectedResult(new long[] {1}));
        assertThat(readWithFilter(builder.in(id, Arrays.asList(null, null)), true)).isEmpty();
    }

    @Test
    public void testInFilterWithDuplicateIdsAndNull() throws Exception {
        PredicateBuilder builder = new PredicateBuilder(snapshotsTable.rowType());
        int id = builder.indexOf("snapshot_id");
        // PredicateBuilder.in nests four equalities, bypassing the flat OR lookup.
        Predicate predicate =
                new CompoundPredicate(
                        Or.INSTANCE,
                        Arrays.asList(
                                builder.equal(id, 1L),
                                builder.equal(id, 2L),
                                builder.equal(id, 1L),
                                builder.equal(id, null)));

        assertThat(readWithFilter(predicate, true, id))
                .containsExactlyInAnyOrder(GenericRow.of(1L), GenericRow.of(2L));
    }

    @Test
    public void testInFilterWithOnlyNull() throws Exception {
        PredicateBuilder builder = new PredicateBuilder(snapshotsTable.rowType());
        Predicate predicate =
                builder.in(builder.indexOf("snapshot_id"), Collections.singletonList(null));

        assertThat(readWithFilter(predicate, true)).isEmpty();
    }

    @Test
    public void testExecuteFilter() throws Exception {
        PredicateBuilder builder = new PredicateBuilder(snapshotsTable.rowType());
        int kind = builder.indexOf("commit_kind");

        assertThat(readWithFilter(builder.contains(kind, BinaryString.fromString("ZZZ")), true))
                .isEmpty();
        assertThat(readWithFilter(builder.contains(kind, BinaryString.fromString("APP")), true))
                .containsExactlyInAnyOrderElementsOf(getExpectedResult(new long[] {1, 2}));
        assertThat(readWithFilter(null, true))
                .containsExactlyInAnyOrderElementsOf(getExpectedResult(new long[] {1, 2}));
    }

    @Test
    public void testExecuteFilterWithSnapshotId() throws Exception {
        PredicateBuilder builder = new PredicateBuilder(snapshotsTable.rowType());
        int id = builder.indexOf("snapshot_id");
        int kind = builder.indexOf("commit_kind");
        Predicate noMatch =
                PredicateBuilder.and(
                        builder.equal(id, 1L),
                        builder.contains(kind, BinaryString.fromString("ZZZ")));
        Predicate match =
                PredicateBuilder.and(
                        builder.in(id, Arrays.asList(2L, 3L)),
                        builder.contains(kind, BinaryString.fromString("APP")));

        assertThat(readWithFilter(noMatch, true)).isEmpty();
        assertThat(readWithFilter(match, true))
                .containsExactlyElementsOf(getExpectedResult(new long[] {2}));
    }

    @Test
    public void testInFilterWithDuplicateIds() throws Exception {
        PredicateBuilder builder = new PredicateBuilder(snapshotsTable.rowType());
        int id = builder.indexOf("snapshot_id");
        Predicate predicate = builder.in(id, Arrays.asList(1L, 1L));

        assertThat(readWithFilter(predicate, true, id)).containsExactly(GenericRow.of(1L));
    }

    @Test
    public void testExecuteFilterBeforeProjection() throws Exception {
        PredicateBuilder builder = new PredicateBuilder(snapshotsTable.rowType());
        int id = builder.indexOf("snapshot_id");
        int kind = builder.indexOf("commit_kind");

        assertThat(readWithFilter(builder.contains(kind, BinaryString.fromString("ZZZ")), true, id))
                .isEmpty();
        assertThat(readWithFilter(builder.contains(kind, BinaryString.fromString("APP")), true, id))
                .containsExactlyInAnyOrder(GenericRow.of(1L), GenericRow.of(2L));
    }

    @Test
    public void testReadSnapshotsWithTransformFilter() throws Exception {
        PredicateBuilder builder = new PredicateBuilder(snapshotsTable.rowType());
        int snapshotIdIdx = snapshotsTable.rowType().getFieldNames().indexOf("snapshot_id");
        int commitKindIdx = snapshotsTable.rowType().getFieldNames().indexOf("commit_kind");
        LowerTransform lowerCommitKind =
                new LowerTransform(
                        Collections.singletonList(
                                new FieldRef(
                                        commitKindIdx,
                                        "commit_kind",
                                        snapshotsTable.rowType().getTypeAt(commitKindIdx))));

        assertThat(
                        readWithFilter(
                                PredicateBuilder.and(
                                        builder.greaterOrEqual(snapshotIdIdx, 2L),
                                        builder.equal(
                                                lowerCommitKind,
                                                BinaryString.fromString("append")))))
                .containsExactlyInAnyOrderElementsOf(getExpectedResult(new long[] {2}));
        assertThat(
                        readWithFilter(
                                builder.equal(lowerCommitKind, BinaryString.fromString("compact"))))
                .isEmpty();

        int schemaIdIdx = snapshotsTable.rowType().getFieldNames().indexOf("schema_id");
        assertThat(
                        readWithFilter(
                                PredicateBuilder.and(
                                        builder.equal(
                                                lowerCommitKind, BinaryString.fromString("append")),
                                        builder.equal(schemaIdIdx, 999L))))
                .isEmpty();
    }

    @Test
    public void testReadSnapshotsWithEqualFilterOnUnknownId() throws Exception {
        PredicateBuilder builder = new PredicateBuilder(snapshotsTable.rowType());
        Predicate predicate =
                builder.equal(snapshotsTable.rowType().getFieldNames().indexOf("snapshot_id"), 99L);

        ReadBuilder readBuilder = snapshotsTable.newReadBuilder().withFilter(predicate);
        List<InternalRow> result = new ArrayList<>();
        readBuilder
                .newRead()
                .createReader(readBuilder.newScan().plan())
                .forEachRemaining(result::add);

        assertThat(result).isEmpty();
    }

    @Test
    public void testReadSnapshotsWithOutOfRangeFilterReturnsEmpty() throws Exception {
        PredicateBuilder builder = new PredicateBuilder(snapshotsTable.rowType());
        int snapshotIdIdx = snapshotsTable.rowType().getFieldNames().indexOf("snapshot_id");

        // snapshots 1 and 2 exist
        // lower bound above the latest snapshot id
        assertThat(readWithFilter(builder.greaterThan(snapshotIdIdx, 99L))).isEmpty();
        // upper bound below the earliest snapshot id
        assertThat(readWithFilter(builder.lessThan(snapshotIdIdx, 1L))).isEmpty();
        // lower bound above the upper bound, both within [earliest, latest]
        assertThat(
                        readWithFilter(
                                PredicateBuilder.and(
                                        builder.greaterThan(snapshotIdIdx, 1L),
                                        builder.lessThan(snapshotIdIdx, 2L))))
                .isEmpty();

        // expire snapshot 1, then query a range that ends below the new earliest snapshot
        FileStoreTable table = (FileStoreTable) catalog.getTable(identifier(tableName));
        table.newExpireSnapshots()
                .config(
                        ExpireConfig.builder()
                                .snapshotRetainMax(1)
                                .snapshotRetainMin(1)
                                .snapshotTimeRetain(Duration.ZERO)
                                .snapshotMaxDeletes(Integer.MAX_VALUE)
                                .build())
                .expire();
        assertThat(snapshotManager.earliestSnapshotId()).isEqualTo(2L);
        assertThat(readWithFilter(builder.lessOrEqual(snapshotIdIdx, 1L))).isEmpty();
        assertThat(readWithFilter(builder.lessOrEqual(snapshotIdIdx, 2L)))
                .containsExactlyElementsOf(getExpectedResult(new long[] {2}));
    }

    private List<InternalRow> readWithFilter(Predicate predicate) throws Exception {
        return readWithFilter(predicate, false);
    }

    private List<InternalRow> readWithFilter(
            Predicate predicate, boolean executeFilter, int... projection) throws Exception {
        ReadBuilder readBuilder = snapshotsTable.newReadBuilder().withFilter(predicate);
        if (projection.length > 0) {
            readBuilder.withProjection(projection);
        }
        TableRead read = readBuilder.newRead();
        if (executeFilter) {
            read = read.executeFilter();
        }
        List<InternalRow> result = new ArrayList<>();
        InternalRowSerializer serializer = new InternalRowSerializer(readBuilder.readType());
        read.createReader(readBuilder.newScan().plan())
                .forEachRemaining(row -> result.add(serializer.copy(row)));
        return result;
    }

    private List<InternalRow> getExpectedResult(long[] snapshotIds) {
        List<InternalRow> expectedRow = new ArrayList<>();
        for (long snapshotId : snapshotIds) {
            Snapshot snapshot = snapshotManager.snapshot(snapshotId);
            expectedRow.add(
                    GenericRow.of(
                            snapshotId,
                            snapshot.schemaId(),
                            BinaryString.fromString(snapshot.commitUser()),
                            snapshot.commitIdentifier(),
                            BinaryString.fromString(snapshot.commitKind().toString()),
                            Timestamp.fromLocalDateTime(
                                    LocalDateTime.ofInstant(
                                            Instant.ofEpochMilli(snapshot.timeMillis()),
                                            ZoneId.systemDefault())),
                            BinaryString.fromString(snapshot.baseManifestList()),
                            BinaryString.fromString(snapshot.deltaManifestList()),
                            BinaryString.fromString(snapshot.changelogManifestList()),
                            snapshot.totalRecordCount(),
                            snapshot.deltaRecordCount(),
                            snapshot.changelogRecordCount(),
                            snapshot.watermark(),
                            snapshot.nextRowId(),
                            snapshot.operation() == null
                                    ? null
                                    : BinaryString.fromString(snapshot.operation().toString()),
                            BinaryString.fromString(snapshot.writerVersion()),
                            null));
        }

        return expectedRow;
    }
}
