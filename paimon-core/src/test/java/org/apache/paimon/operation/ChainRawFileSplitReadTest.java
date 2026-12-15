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
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.serializer.InternalRowSerializer;
import org.apache.paimon.disk.IOManagerImpl;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.options.Options;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.FileSystemSchemaManager;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.CatalogEnvironment;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.PrimaryKeyFileStoreTable;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.InnerTableWrite;
import org.apache.paimon.table.sink.StreamTableCommit;
import org.apache.paimon.table.source.ChainSplit;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.table.source.Splits;
import org.apache.paimon.table.source.TableScan;
import org.apache.paimon.table.source.splitread.PrimaryKeyTableRawFileSplitReadProvider;
import org.apache.paimon.table.source.splitread.SplitReadProvider;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowKind;
import org.apache.paimon.types.RowType;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for raw file reads on raw-convertible {@link ChainSplit}s. */
public class ChainRawFileSplitReadTest {

    private static final String SNAPSHOT_BRANCH = "snapshot";
    private static final String DELTA_BRANCH = "delta";

    @TempDir java.nio.file.Path tempDir;

    private final LocalFileIO fileIO = LocalFileIO.create();
    private Path tablePath;
    private long commitId = 0;

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testSnapshotOnlyChainSplitUsesRawRead(boolean deletionVectors) throws Exception {
        createTable(deletionVectors);

        FileStoreTable snapshot = loadBranch(SNAPSHOT_BRANCH);
        if (deletionVectors) {
            // Lookup compaction produces non-L0 files with deletion vectors and zero delete rows.
            write(snapshot, row(RowKind.INSERT, 1L, 1L, "s1", "20250810"), false);
            write(snapshot, row(RowKind.INSERT, 2L, 1L, "s2", "20250810"), false);
            write(snapshot, row(RowKind.INSERT, 2L, 2L, "s2_new", "20250810"), false);
        } else {
            write(snapshot, row(RowKind.INSERT, 1L, 1L, "s1", "20250810"), true);
            write(snapshot, row(RowKind.INSERT, 2L, 1L, "s2", "20250810"), true);
        }

        FileStoreTable delta = loadBranch(DELTA_BRANCH);
        write(delta, row(RowKind.INSERT, 4L, 1L, "d4", "20250811"), true);

        FileStoreTable chainTable = load();
        PrimaryKeyFileStoreTable deltaStoreTable = (PrimaryKeyFileStoreTable) delta;
        assertThat(deltaStoreTable.store().newBatchRawFileRead())
                .isInstanceOf(ChainRawFileSplitRead.class);

        PrimaryKeyTableRawFileSplitReadProvider rawProvider =
                new PrimaryKeyTableRawFileSplitReadProvider(
                        () -> deltaStoreTable.store().newBatchRawFileRead(), read -> {});

        // 1. Snapshot-only partition produces a raw-convertible ChainSplit matched by rawProvider.
        List<Split> snapshotSplits = planPartition(chainTable, "20250810");
        assertThat(snapshotSplits).isNotEmpty();
        for (Split split : snapshotSplits) {
            Split inner = Splits.underlying(split);
            assertThat(inner).isInstanceOf(ChainSplit.class);
            ChainSplit chainSplit = (ChainSplit) inner;
            assertThat(chainSplit.rawConvertible()).isTrue();
            if (deletionVectors) {
                assertThat(chainSplit.deletionFiles()).isPresent();
                assertThat(chainSplit.deletionFiles().get()).anyMatch(dv -> dv != null);
            }
            assertThat(rawProvider.match(chainSplit, new SplitReadProvider.Context(false)))
                    .isTrue();
            assertThat(rawProvider.match(chainSplit, new SplitReadProvider.Context(true)))
                    .isFalse();
        }

        List<String> snapshotRows = readPartition(chainTable, "20250810", null);
        if (deletionVectors) {
            assertThat(snapshotRows)
                    .containsExactlyInAnyOrder("+I(1,1,s1,20250810)", "+I(2,2,s2_new,20250810)");
        } else {
            assertThat(snapshotRows)
                    .containsExactlyInAnyOrder("+I(1,1,s1,20250810)", "+I(2,1,s2,20250810)");
        }

        // Value filter pushdown on snapshot-only raw read.
        PredicateBuilder pb = new PredicateBuilder(chainTable.rowType());
        List<String> filtered =
                readPartition(chainTable, "20250810", pb.equal(2, BinaryString.fromString("s1")));
        assertThat(filtered).containsExactly("+I(1,1,s1,20250810)");

        // 2. Delta-merged partition produces a non-raw-convertible ChainSplit (stays on MOR).
        List<Split> mergedSplits = planPartition(chainTable, "20250811");
        assertThat(mergedSplits).isNotEmpty();
        for (Split split : mergedSplits) {
            Split inner = Splits.underlying(split);
            assertThat(inner).isInstanceOf(ChainSplit.class);
            ChainSplit chainSplit = (ChainSplit) inner;
            assertThat(chainSplit.rawConvertible()).isFalse();
            assertThat(rawProvider.match(chainSplit, new SplitReadProvider.Context(false)))
                    .isFalse();
        }

        List<String> mergedRows = readPartition(chainTable, "20250811", null);
        if (deletionVectors) {
            assertThat(mergedRows)
                    .containsExactlyInAnyOrder(
                            "+I(1,1,s1,20250811)",
                            "+I(2,2,s2_new,20250811)",
                            "+I(4,1,d4,20250811)");
        } else {
            assertThat(mergedRows)
                    .containsExactlyInAnyOrder(
                            "+I(1,1,s1,20250811)", "+I(2,1,s2,20250811)", "+I(4,1,d4,20250811)");
        }
    }

    @Test
    public void testSnapshotPartitionWithDeleteRowsFallsBackToMergeRead() throws Exception {
        createTable(false);

        FileStoreTable snapshot = loadBranch(SNAPSHOT_BRANCH);
        write(snapshot, row(RowKind.INSERT, 1L, 1L, "s1", "20250810"), true);
        write(snapshot, row(RowKind.DELETE, 1L, 2L, "s1", "20250810"), true);

        FileStoreTable chainTable = load();
        List<Split> splits = planPartition(chainTable, "20250810");
        assertThat(splits).isNotEmpty();
        for (Split split : splits) {
            ChainSplit chainSplit = (ChainSplit) Splits.underlying(split);
            assertThat(chainSplit.rawConvertible()).isFalse();
        }
        assertThat(readPartition(chainTable, "20250810", null)).isEmpty();
    }

    @Test
    public void testSnapshotRawReadWithCrossBranchSchemaEvolution() throws Exception {
        createTable(false);

        SchemaManager mainSm = new FileSystemSchemaManager(fileIO, tablePath);
        SchemaManager snapshotSm = new FileSystemSchemaManager(fileIO, tablePath, SNAPSHOT_BRANCH);
        SchemaManager deltaSm = new FileSystemSchemaManager(fileIO, tablePath, DELTA_BRANCH);

        // Snapshot writes under schemaId=2 (option bump only, 4 columns).
        snapshotSm.commitChanges(SchemaChange.setOption("snapshot.marker", "1"));
        write(loadBranch(SNAPSHOT_BRANCH), row(RowKind.INSERT, 1L, 1L, "s1", "20250810"), true);

        // Add column on all branches: delta/main become schemaId=2 (5 cols), snapshot becomes 3.
        SchemaChange addCol = SchemaChange.addColumn("extra", DataTypes.STRING());
        mainSm.commitChanges(addCol);
        deltaSm.commitChanges(addCol);
        snapshotSm.commitChanges(addCol);

        FileStoreTable chainTable = load();
        List<Split> splits = planPartition(chainTable, "20250810");
        assertThat(splits).isNotEmpty();
        assertThat(((ChainSplit) Splits.underlying(splits.get(0))).rawConvertible()).isTrue();

        ReadBuilder rb = chainTable.newReadBuilder();
        rb.withPartitionFilter(Collections.singletonMap("dt", "20250810"));
        InternalRowSerializer serializer = new InternalRowSerializer(chainTable.rowType());
        List<String> rows = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                rb.newRead().executeFilter().createReader(rb.newScan().plan().splits())) {
            reader.forEachRemaining(
                    r -> {
                        InternalRow copy = serializer.copy(r);
                        rows.add(
                                String.format(
                                        "%d,%d,%s,%s,%s",
                                        copy.getLong(0),
                                        copy.getLong(1),
                                        copy.getString(2),
                                        copy.getString(3),
                                        copy.isNullAt(4) ? "null" : copy.getString(4)));
                    });
        }
        assertThat(rows).containsExactly("1,1,s1,20250810,null");
    }

    private void createTable(boolean deletionVectors) throws Exception {
        tablePath = new Path("file://" + tempDir + "/chain_raw_read_" + deletionVectors);
        SchemaManager schemaManager = new FileSystemSchemaManager(fileIO, tablePath);
        Options options = new Options();
        options.set(CoreOptions.BUCKET, 1);
        options.set(CoreOptions.BUCKET_KEY, "k");
        options.set(CoreOptions.SEQUENCE_FIELD, "seq");
        options.set(CoreOptions.MERGE_ENGINE, CoreOptions.MergeEngine.DEDUPLICATE);
        options.set(CoreOptions.CHAIN_TABLE_ENABLED, true);
        options.set(CoreOptions.PARTITION_TIMESTAMP_PATTERN, "$dt");
        options.set(CoreOptions.PARTITION_TIMESTAMP_FORMATTER, "yyyyMMdd");
        options.set(CoreOptions.PATH, tablePath.toString());
        options.set(CoreOptions.DELETION_VECTORS_ENABLED, deletionVectors);

        Schema schema =
                new Schema(
                        RowType.of(
                                        new DataType[] {
                                            DataTypes.BIGINT(),
                                            DataTypes.BIGINT(),
                                            DataTypes.STRING(),
                                            DataTypes.STRING()
                                        },
                                        new String[] {"k", "seq", "v", "dt"})
                                .getFields(),
                        Collections.singletonList("dt"),
                        Arrays.asList("dt", "k"),
                        options.toMap(),
                        "");
        schemaManager.createTable(schema);
        FileStoreTable table = load();
        table.createBranch(SNAPSHOT_BRANCH);
        table.createBranch(DELTA_BRANCH);

        SchemaChange setSnapshot =
                SchemaChange.setOption(
                        CoreOptions.SCAN_FALLBACK_SNAPSHOT_BRANCH.key(), SNAPSHOT_BRANCH);
        SchemaChange setDelta =
                SchemaChange.setOption(CoreOptions.SCAN_FALLBACK_DELTA_BRANCH.key(), DELTA_BRANCH);
        new FileSystemSchemaManager(fileIO, tablePath).commitChanges(setSnapshot, setDelta);
        new FileSystemSchemaManager(fileIO, tablePath, SNAPSHOT_BRANCH)
                .commitChanges(setSnapshot, setDelta);
        new FileSystemSchemaManager(fileIO, tablePath, DELTA_BRANCH)
                .commitChanges(setSnapshot, setDelta);
    }

    private FileStoreTable load() {
        TableSchema schema = new FileSystemSchemaManager(fileIO, tablePath).latest().get();
        return FileStoreTableFactory.create(fileIO, tablePath, schema, CatalogEnvironment.empty());
    }

    private FileStoreTable loadBranch(String branchName) {
        TableSchema schema =
                new FileSystemSchemaManager(fileIO, tablePath, branchName).latest().get();
        Options options = new Options(schema.options());
        options.set(CoreOptions.BRANCH, branchName);
        return FileStoreTableFactory.create(
                fileIO, tablePath, schema.copy(options.toMap()), CatalogEnvironment.empty());
    }

    private void write(FileStoreTable table, GenericRow rowData, boolean fullCompact)
            throws Exception {
        try (InnerTableWrite write =
                table.newWrite("u").withIOManager(new IOManagerImpl(tempDir.toString()))) {
            write.write(rowData);
            if (fullCompact) {
                write.compact(
                        org.apache.paimon.data.BinaryRow.singleColumn(rowData.getString(3)),
                        0,
                        true);
            }
            long id = commitId++;
            try (StreamTableCommit commit = table.newCommit("u")) {
                List<CommitMessage> messages = write.prepareCommit(true, id);
                commit.commit(id, messages);
            }
        }
    }

    private List<Split> planPartition(FileStoreTable table, String dt) {
        ReadBuilder rb = table.newReadBuilder();
        rb.withPartitionFilter(Collections.singletonMap("dt", dt));
        return rb.newScan().plan().splits();
    }

    private List<String> readPartition(FileStoreTable table, String dt, Predicate filter)
            throws Exception {
        ReadBuilder rb = table.newReadBuilder();
        Map<String, String> partSpec = new HashMap<>();
        partSpec.put("dt", dt);
        rb.withPartitionFilter(partSpec);
        if (filter != null) {
            rb.withFilter(filter);
        }
        TableScan.Plan plan = rb.newScan().plan();
        InternalRowSerializer serializer = new InternalRowSerializer(table.rowType());
        List<String> rows = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                rb.newRead().executeFilter().createReader(plan.splits())) {
            reader.forEachRemaining(
                    row -> {
                        InternalRow copy = serializer.copy(row);
                        rows.add(
                                String.format(
                                        "%s(%d,%d,%s,%s)",
                                        copy.getRowKind().shortString(),
                                        copy.getLong(0),
                                        copy.getLong(1),
                                        copy.getString(2),
                                        copy.getString(3)));
                    });
        }
        return rows;
    }

    private static GenericRow row(RowKind kind, long k, long seq, String v, String dt) {
        return GenericRow.ofKind(
                kind, k, seq, BinaryString.fromString(v), BinaryString.fromString(dt));
    }
}
