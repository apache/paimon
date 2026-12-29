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

package org.apache.paimon.io;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.serializer.InternalRowSerializer;
import org.apache.paimon.disk.IOManagerImpl;
import org.apache.paimon.format.FormatKey;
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
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.InnerTableWrite;
import org.apache.paimon.table.sink.StreamTableCommit;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.TableScan;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowKind;
import org.apache.paimon.types.RowType;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for branch-aware schema caching in {@link ChainKeyValueFileReaderFactory}. */
public class ChainKeyValueFileReaderFactoryTest {

    private static final String SNAPSHOT_BRANCH = "snapshot";
    private static final String DELTA_BRANCH = "delta";

    @TempDir java.nio.file.Path tempDir;

    private final LocalFileIO fileIO = LocalFileIO.create();
    private Path tablePath;
    private long commitId = 0;

    @Test
    public void testFormatKeyDistinguishesBranch() {
        FormatKey snapshotKey = new FormatKey(1L, "parquet", null, SNAPSHOT_BRANCH);
        FormatKey deltaKey = new FormatKey(1L, "parquet", null, DELTA_BRANCH);
        FormatKey nullBranchKey = new FormatKey(1L, "parquet");

        assertThat(snapshotKey).isNotEqualTo(deltaKey);
        assertThat(snapshotKey).isNotEqualTo(nullBranchKey);
        assertThat(nullBranchKey).isEqualTo(new FormatKey(1L, "parquet", null, null));
    }

    @Test
    public void testChainReadWithSameSchemaIdDifferentBranchSchemas() throws Exception {
        tablePath = new Path("file://" + tempDir + "/chain_cross_branch_schema");
        SchemaManager mainSchemaManager = new FileSystemSchemaManager(fileIO, tablePath);
        Options options = new Options();
        options.set(CoreOptions.BUCKET, 1);
        options.set(CoreOptions.BUCKET_KEY, "k");
        options.set(CoreOptions.SEQUENCE_FIELD, "seq");
        options.set(CoreOptions.MERGE_ENGINE, CoreOptions.MergeEngine.DEDUPLICATE);
        options.set(CoreOptions.CHAIN_TABLE_ENABLED, true);
        options.set(CoreOptions.PARTITION_TIMESTAMP_PATTERN, "$dt");
        options.set(CoreOptions.PARTITION_TIMESTAMP_FORMATTER, "yyyyMMdd");
        options.set(CoreOptions.PATH, tablePath.toString());

        Schema schema =
                new Schema(
                        RowType.of(
                                        new DataType[] {
                                            DataTypes.BIGINT(),
                                            DataTypes.BIGINT(),
                                            DataTypes.INT(),
                                            DataTypes.STRING()
                                        },
                                        new String[] {"k", "seq", "v", "dt"})
                                .getFields(),
                        Collections.singletonList("dt"),
                        Arrays.asList("dt", "k"),
                        options.toMap(),
                        "");
        mainSchemaManager.createTable(schema);
        FileStoreTable mainTable = load();
        mainTable.createBranch(SNAPSHOT_BRANCH);
        mainTable.createBranch(DELTA_BRANCH);

        SchemaManager snapshotSchemaManager =
                new FileSystemSchemaManager(fileIO, tablePath, SNAPSHOT_BRANCH);
        SchemaManager deltaSchemaManager =
                new FileSystemSchemaManager(fileIO, tablePath, DELTA_BRANCH);

        // Configure fallback branches on all three branches (schemaId becomes 1 on each branch).
        SchemaChange setSnapshot =
                SchemaChange.setOption(
                        CoreOptions.SCAN_FALLBACK_SNAPSHOT_BRANCH.key(), SNAPSHOT_BRANCH);
        SchemaChange setDelta =
                SchemaChange.setOption(CoreOptions.SCAN_FALLBACK_DELTA_BRANCH.key(), DELTA_BRANCH);
        mainSchemaManager.commitChanges(setSnapshot, setDelta);
        snapshotSchemaManager.commitChanges(setSnapshot, setDelta);
        deltaSchemaManager.commitChanges(setSnapshot, setDelta);

        // Snapshot writes under schemaId=2 (only an option bump, v is still INT).
        snapshotSchemaManager.commitChanges(SchemaChange.setOption("snapshot.only.marker", "true"));
        FileStoreTable snapshotV2 = loadBranch(SNAPSHOT_BRANCH);
        assertThat(snapshotV2.schema().id()).isEqualTo(2L);
        write(
                snapshotV2,
                GenericRow.ofKind(
                        RowKind.INSERT, 1L, 1L, 100, BinaryString.fromString("20250810")));
        write(
                snapshotV2,
                GenericRow.ofKind(
                        RowKind.INSERT, 2L, 1L, 200, BinaryString.fromString("20250810")));

        // Widen column v from INT to BIGINT on all branches:
        // - delta & main become schemaId=2 (v is BIGINT)
        // - snapshot becomes schemaId=3 (v is BIGINT)
        // Now snapshot's data file has schemaId=2 (INT), while delta's data file ALSO has
        // schemaId=2 (BIGINT), and delta's latest schemaId is ALSO 2 (BIGINT).
        SchemaChange widenV = SchemaChange.updateColumnType("v", DataTypes.BIGINT());
        mainSchemaManager.commitChanges(widenV);
        deltaSchemaManager.commitChanges(widenV);
        snapshotSchemaManager.commitChanges(widenV);

        FileStoreTable deltaV2 = loadBranch(DELTA_BRANCH);
        assertThat(deltaV2.schema().id()).isEqualTo(2L);
        write(
                deltaV2,
                GenericRow.ofKind(
                        RowKind.INSERT, 2L, 2L, 2000L, BinaryString.fromString("20250811")));
        write(
                deltaV2,
                GenericRow.ofKind(
                        RowKind.INSERT, 3L, 1L, 3000L, BinaryString.fromString("20250811")));

        FileStoreTable chainTable = load();
        List<String> allRows = readPartition(chainTable, "20250811", null);
        assertThat(allRows)
                .containsExactlyInAnyOrder(
                        "+I(1,1,100,20250811)", "+I(2,2,2000,20250811)", "+I(3,1,3000,20250811)");

        // Also test with a pushed-down predicate on column v (BIGINT in tableSchema id=2,
        // INT in snapshot's fileSchema id=2) to cover FormatReaderMapping#readFilters.
        PredicateBuilder pb = new PredicateBuilder(chainTable.rowType());
        List<String> filteredRows = readPartition(chainTable, "20250811", pb.equal(2, 100L));
        assertThat(filteredRows).containsExactly("+I(1,1,100,20250811)");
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

    private void write(FileStoreTable table, GenericRow rowData) throws Exception {
        try (InnerTableWrite write =
                table.newWrite("u").withIOManager(new IOManagerImpl(tempDir.toString()))) {
            write.write(rowData);
            long id = commitId++;
            try (StreamTableCommit commit = table.newCommit("u")) {
                List<CommitMessage> messages = write.prepareCommit(true, id);
                commit.commit(id, messages);
            }
        }
    }

    private List<String> readPartition(FileStoreTable table, String dt, Predicate extraFilter)
            throws Exception {
        ReadBuilder rb = table.newReadBuilder();
        Map<String, String> partSpec = new HashMap<>();
        partSpec.put("dt", dt);
        rb.withPartitionFilter(partSpec);
        if (extraFilter != null) {
            rb.withFilter(extraFilter);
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
                                        "%s(%d,%d,%d,%s)",
                                        copy.getRowKind().shortString(),
                                        copy.getLong(0),
                                        copy.getLong(1),
                                        copy.getLong(2),
                                        copy.getString(3)));
                    });
        }
        return rows;
    }
}
