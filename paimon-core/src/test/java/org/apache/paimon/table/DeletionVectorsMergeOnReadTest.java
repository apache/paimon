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

import org.apache.paimon.CoreOptions;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.fs.Path;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.options.Options;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.schema.FileSystemSchemaManager;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.source.ChainSplit;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.table.source.StreamTableScan;
import org.apache.paimon.table.source.TableScan;
import org.apache.paimon.types.DataTypes;

import org.junit.jupiter.api.BeforeEach;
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
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;

/** Test for {@link CoreOptions#DELETION_VECTORS_MERGE_ON_READ}. */
public class DeletionVectorsMergeOnReadTest {

    @TempDir java.nio.file.Path tempDir;

    private Catalog catalog;
    private final Identifier identifier = Identifier.create("my_db", "T");

    @BeforeEach
    public void before() throws Exception {
        Options options = new Options();
        options.set("warehouse", new Path(tempDir.toString() + "/warehouse").toUri().toString());
        catalog = CatalogFactory.createCatalog(CatalogContext.create(options));
        catalog.createDatabase("my_db", true);
    }

    private FileStoreTable createTable(boolean mergeOnRead) throws Exception {
        Schema.Builder schemaBuilder = Schema.newBuilder();
        schemaBuilder.column("k", DataTypes.INT());
        schemaBuilder.column("v", DataTypes.INT());
        schemaBuilder.primaryKey("k");
        schemaBuilder.option("bucket", "1");
        schemaBuilder.option("deletion-vectors.enabled", "true");
        schemaBuilder.option("write-only", "true");
        if (mergeOnRead) {
            schemaBuilder.option("deletion-vectors.merge-on-read", "true");
        }
        catalog.createTable(identifier, schemaBuilder.build(), true);
        return (FileStoreTable) catalog.getTable(identifier);
    }

    private void writeCommit(FileStoreTable table, GenericRow... rows) throws Exception {
        BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
        BatchTableWrite write = writeBuilder.newWrite();
        for (GenericRow row : rows) {
            write.write(row);
        }
        writeBuilder.newCommit().commit(write.prepareCommit());
        write.close();
    }

    private List<GenericRow> query(FileStoreTable table) throws Exception {
        ReadBuilder readBuilder = table.newReadBuilder();
        TableScan.Plan plan = readBuilder.newScan().plan();
        List<GenericRow> result = new ArrayList<>();
        readBuilder
                .newRead()
                .createReader(plan)
                .forEachRemaining(row -> result.add(GenericRow.of(row.getInt(0), row.getInt(1))));
        return result;
    }

    @Test
    public void testDefaultSkipsLevel0() throws Exception {
        FileStoreTable table = createTable(false);

        writeCommit(table, GenericRow.of(1, 10), GenericRow.of(2, 20));
        writeCommit(table, GenericRow.of(1, 11), GenericRow.of(3, 30));

        // write-only mode, no compaction, all files at level 0
        // default DV mode skips level 0 — only the first commit's compacted data is visible
        // since no compaction has run, no data should be visible from level > 0
        List<GenericRow> result = query(table);
        assertThat(result).isEmpty();
    }

    @Test
    public void testMergeOnReadReadsLevel0() throws Exception {
        FileStoreTable table = createTable(true);

        writeCommit(table, GenericRow.of(1, 10), GenericRow.of(2, 20));
        writeCommit(table, GenericRow.of(1, 11), GenericRow.of(3, 30));

        // merge-on-read enabled, level 0 data is visible via MOR
        List<GenericRow> result = query(table);
        assertThat(result)
                .containsExactlyInAnyOrder(
                        GenericRow.of(1, 11), GenericRow.of(2, 20), GenericRow.of(3, 30));
    }

    @Test
    public void testMergeOnReadWithQueryHint() throws Exception {
        FileStoreTable table = createTable(false);

        writeCommit(table, GenericRow.of(1, 10), GenericRow.of(2, 20));
        writeCommit(table, GenericRow.of(1, 11), GenericRow.of(3, 30));

        // default: no data visible (L0 skipped)
        assertThat(query(table)).isEmpty();

        // override with dynamic option to enable merge-on-read
        table = table.copy(Collections.singletonMap("deletion-vectors.merge-on-read", "true"));
        List<GenericRow> result = query(table);
        assertThat(result)
                .containsExactlyInAnyOrder(
                        GenericRow.of(1, 11), GenericRow.of(2, 20), GenericRow.of(3, 30));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testFilterPartialUpdateWithLevel0(boolean compactFirst) throws Exception {
        FileStoreTable table = createMergeEngineTable("partial-update");
        writeCommit(table, compactFirst, GenericRow.of(1, 10, null));
        writeCommit(table, false, GenericRow.of(1, null, 20));

        // no single file has a row with a = 10 and b = 20
        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        Predicate filter = PredicateBuilder.and(builder.equal(1, 10), builder.equal(2, 20));
        assertThat(query(table.newReadBuilder().withFilter(filter)))
                .containsExactly(GenericRow.of(1, 10, 20));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testFilterAggregationWithLevel0(boolean compactFirst) throws Exception {
        FileStoreTable table = createMergeEngineTable("aggregation");
        writeCommit(table, compactFirst, GenericRow.of(1, 60, 1));
        writeCommit(table, false, GenericRow.of(1, 50, 1));

        // 60 + 50 matches, but neither file has a value above 100
        Predicate filter = new PredicateBuilder(table.rowType()).greaterThan(1, 100);
        assertThat(query(table.newReadBuilder().withFilter(filter)))
                .containsExactly(GenericRow.of(1, 110, 2));
    }

    @Test
    public void testShardKeepsOverlappingFilesTogether() throws Exception {
        FileStoreTable table = createMergeEngineTable("aggregation");
        for (int i = 0; i < 8; i++) {
            writeCommit(table, i == 0, GenericRow.of(1, 1, 1));
        }

        List<GenericRow> result = new ArrayList<>();
        for (int shard = 0; shard < 3; shard++) {
            result.addAll(query(table.newReadBuilder().withShard(shard, 3)));
        }
        assertThat(result).containsExactly(GenericRow.of(1, 8, 8));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testStreamingShardUnaffectedByMergeOnRead(boolean mergeOnReadFirst)
            throws Exception {
        FileStoreTable table =
                createTable(false).copy(Collections.singletonMap("changelog-producer", "input"));
        int numKeys = 12;
        for (int i = 0; i < numKeys; i++) {
            writeCommit(table, GenericRow.of(i, i));
        }

        // only shard 0 has consumed the changes before all shards restart with the option changed
        List<Integer> keys = new ArrayList<>();
        Long[] checkpoints = new Long[] {1L, 1L, 1L};
        checkpoints[0] = readStream(withMergeOnRead(table, mergeOnReadFirst), 0, 1L, keys);
        for (int shard = 0; shard < 3; shard++) {
            readStream(withMergeOnRead(table, !mergeOnReadFirst), shard, checkpoints[shard], keys);
        }
        assertThat(keys)
                .containsExactlyInAnyOrderElementsOf(
                        IntStream.range(0, numKeys).boxed().collect(Collectors.toList()));
    }

    @ParameterizedTest
    @ValueSource(strings = {"aggregation", "partial-update", "deduplicate"})
    public void testFilterAuditLogDiff(String mergeEngine) throws Exception {
        FileStoreTable table = createMergeEngineTable(mergeEngine);
        boolean sum = mergeEngine.equals("aggregation");
        writeCommit(table, GenericRow.of(1, 60, 1), GenericRow.of(2, 120, 1));
        writeCommit(table, GenericRow.of(1, sum ? 50 : 110, 1));
        overwrite(table, GenericRow.of(1, 90, 3));

        Map<String, String> options = new HashMap<>();
        options.put("incremental-between", "2,3");
        options.put("incremental-between-scan-mode", "diff");
        Table auditLog = catalog.getTable(new Identifier("my_db", "T$audit_log")).copy(options);
        assertThat(queryAuditLog(auditLog, null)).containsExactlyInAnyOrder("+I 1 90", "-D 2 120");

        // key 1 was 110 and is 90 now, it is not deleted
        PredicateBuilder builder = new PredicateBuilder(auditLog.rowType());
        Predicate valueFilter = builder.greaterThan(2, 100);
        assertThat(queryAuditLog(auditLog, valueFilter)).containsExactly("-D 2 120");
        assertThat(queryAuditLog(auditLog, PredicateBuilder.and(builder.equal(1, 1), valueFilter)))
                .isEmpty();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testShardedDiffKeepsVersionsTogether(boolean mergeOnRead) throws Exception {
        FileStoreTable table = withMergeOnRead(createTable(false), mergeOnRead);
        int numKeys = 12;
        for (int i = 0; i < numKeys; i++) {
            writeCommit(table, GenericRow.of(i, i));
        }
        // rewrite all keys to new files, and only change the last one
        overwrite(table, GenericRow.of(0, 0));
        for (int i = 1; i < numKeys; i++) {
            writeCommit(table, GenericRow.of(i, i == numKeys - 1 ? 100 : i));
        }

        Map<String, String> options = new HashMap<>();
        options.put("incremental-between", numKeys + "," + 2 * numKeys);
        options.put("incremental-between-scan-mode", "diff");
        List<Integer> keys = new ArrayList<>();
        readShards(table.copy(options)).forEach(keys::addAll);
        assertThat(keys).containsExactly(numKeys - 1);
    }

    @ParameterizedTest
    @ValueSource(strings = {"changelog", "delta"})
    public void testBatchChangelogShardUnaffectedByMergeOnRead(String scanMode) throws Exception {
        FileStoreTable table =
                createTable(false).copy(Collections.singletonMap("changelog-producer", "input"));
        for (int i = 0; i < 12; i++) {
            writeCommit(table, GenericRow.of(i, i));
        }

        Map<String, String> options = new HashMap<>();
        options.put("incremental-between", "0,12");
        options.put("incremental-between-scan-mode", scanMode);
        table = table.copy(options);
        assertThat(readShards(withMergeOnRead(table, true)))
                .isEqualTo(readShards(withMergeOnRead(table, false)));
    }

    @Test
    public void testChainTableStreamingShardStartsAtDifferentSnapshots() throws Exception {
        Schema.Builder schemaBuilder = Schema.newBuilder();
        schemaBuilder.column("dt", DataTypes.STRING());
        schemaBuilder.column("k", DataTypes.INT());
        schemaBuilder.column("v", DataTypes.INT());
        schemaBuilder.partitionKeys("dt");
        schemaBuilder.primaryKey("dt", "k");
        schemaBuilder.option("bucket", "1");
        schemaBuilder.option("sequence.field", "v");
        schemaBuilder.option("deletion-vectors.enabled", "true");
        schemaBuilder.option("deletion-vectors.merge-on-read", "true");
        schemaBuilder.option("write-only", "true");
        catalog.createTable(identifier, schemaBuilder.build(), true);
        FileStoreTable main = (FileStoreTable) catalog.getTable(identifier);
        main.createBranch("snapshot");
        main.createBranch("delta");
        List<SchemaChange> chainOptions =
                Arrays.asList(
                        SchemaChange.setOption("chain-table.enabled", "true"),
                        SchemaChange.setOption("scan.fallback-snapshot-branch", "snapshot"),
                        SchemaChange.setOption("scan.fallback-delta-branch", "delta"),
                        SchemaChange.setOption("partition.timestamp-pattern", "$dt"),
                        SchemaChange.setOption("partition.timestamp-formatter", "yyyyMMdd"));
        for (String branch : new String[] {"snapshot", "delta"}) {
            new FileSystemSchemaManager(main.fileIO(), main.location(), branch)
                    .commitChanges(chainOptions);
        }
        catalog.alterTable(identifier, chainOptions, false);
        FileStoreTable table = (FileStoreTable) catalog.getTable(identifier);
        FileStoreTable delta =
                (FileStoreTable) catalog.getTable(new Identifier("my_db", "T", "delta"));

        // shards 1 and 2 start before the files are written, shard 0 starts after that
        List<StreamTableScan> scans = new ArrayList<>();
        for (int shard = 0; shard < 3; shard++) {
            scans.add(table.newReadBuilder().withShard(shard, 3).newStreamScan());
        }
        assertThat(scans.get(1).plan().splits()).isEmpty();
        assertThat(scans.get(2).plan().splits()).isEmpty();
        int numFiles = 12;
        for (int i = 0; i < numFiles; i++) {
            writeCommit(delta, GenericRow.of(BinaryString.fromString("20250808"), i, i));
        }

        List<String> files = new ArrayList<>();
        for (StreamTableScan scan : scans) {
            // the starting plan and one plan for each commit
            for (int i = 0; i <= numFiles; i++) {
                for (Split split : scan.plan().splits()) {
                    List<DataFileMeta> dataFiles =
                            split instanceof ChainSplit
                                    ? ((ChainSplit) split).dataFiles()
                                    : ((DataSplit) split).dataFiles();
                    dataFiles.forEach(file -> files.add(file.fileName()));
                }
            }
        }
        assertThat(files).hasSize(numFiles).doesNotHaveDuplicates();
    }

    /** Returns the sorted keys read by each of 3 shards. */
    private List<List<Integer>> readShards(FileStoreTable table) throws Exception {
        List<List<Integer>> result = new ArrayList<>();
        for (int shard = 0; shard < 3; shard++) {
            ReadBuilder readBuilder = table.newReadBuilder().withShard(shard, 3);
            List<Integer> keys = new ArrayList<>();
            readBuilder
                    .newRead()
                    .createReader(readBuilder.newScan().plan())
                    .forEachRemaining(row -> keys.add(row.getInt(0)));
            Collections.sort(keys);
            result.add(keys);
        }
        return result;
    }

    private List<String> queryAuditLog(Table auditLog, Predicate filter) throws Exception {
        ReadBuilder readBuilder = auditLog.newReadBuilder().withFilter(filter);
        List<String> result = new ArrayList<>();
        readBuilder
                .newRead()
                .executeFilter()
                .createReader(readBuilder.newScan().plan())
                .forEachRemaining(
                        row ->
                                result.add(
                                        row.getString(0)
                                                + " "
                                                + row.getInt(1)
                                                + " "
                                                + row.getInt(2)));
        return result;
    }

    private void overwrite(FileStoreTable table, GenericRow row) throws Exception {
        BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder().withOverwrite();
        try (BatchTableWrite write = writeBuilder.newWrite();
                BatchTableCommit commit = writeBuilder.newCommit()) {
            write.write(row);
            commit.commit(write.prepareCommit());
        }
    }

    private FileStoreTable withMergeOnRead(FileStoreTable table, boolean mergeOnRead) {
        return table.copy(
                Collections.singletonMap(
                        "deletion-vectors.merge-on-read", String.valueOf(mergeOnRead)));
    }

    /** Reads all available changes of a shard, and returns its checkpoint. */
    private Long readStream(FileStoreTable table, int shard, Long checkpoint, List<Integer> keys)
            throws Exception {
        ReadBuilder readBuilder = table.newReadBuilder().withShard(shard, 3);
        StreamTableScan scan = readBuilder.newStreamScan();
        scan.restore(checkpoint);
        TableScan.Plan plan = scan.plan();
        while (!plan.splits().isEmpty()) {
            readBuilder
                    .newRead()
                    .createReader(plan)
                    .forEachRemaining(row -> keys.add(row.getInt(0)));
            plan = scan.plan();
        }
        return scan.checkpoint();
    }

    private FileStoreTable createMergeEngineTable(String mergeEngine) throws Exception {
        Schema.Builder schemaBuilder = Schema.newBuilder();
        schemaBuilder.column("k", DataTypes.INT());
        schemaBuilder.column("a", DataTypes.INT());
        schemaBuilder.column("b", DataTypes.INT());
        schemaBuilder.primaryKey("k");
        schemaBuilder.option("bucket", "1");
        schemaBuilder.option("merge-engine", mergeEngine);
        if (mergeEngine.equals("aggregation")) {
            schemaBuilder.option("fields.default-aggregate-function", "sum");
        }
        schemaBuilder.option("deletion-vectors.enabled", "true");
        schemaBuilder.option("deletion-vectors.merge-on-read", "true");
        schemaBuilder.option("write-only", "true");
        catalog.createTable(identifier, schemaBuilder.build(), true);
        return (FileStoreTable) catalog.getTable(identifier);
    }

    private void writeCommit(FileStoreTable table, boolean compact, GenericRow row)
            throws Exception {
        BatchWriteBuilder writeBuilder =
                table.copy(Collections.singletonMap("write-only", String.valueOf(!compact)))
                        .newBatchWriteBuilder();
        try (BatchTableWrite write = writeBuilder.newWrite();
                BatchTableCommit commit = writeBuilder.newCommit()) {
            write.withIOManager(IOManager.create(tempDir.toString()));
            write.write(row);
            if (compact) {
                write.compact(BinaryRow.EMPTY_ROW, 0, true);
            }
            commit.commit(write.prepareCommit());
        }
    }

    private List<GenericRow> query(ReadBuilder readBuilder) throws Exception {
        List<GenericRow> result = new ArrayList<>();
        readBuilder
                .newRead()
                .executeFilter()
                .createReader(readBuilder.newScan().plan())
                .forEachRemaining(
                        row ->
                                result.add(
                                        GenericRow.of(
                                                row.getInt(0), row.getInt(1), row.getInt(2))));
        return result;
    }
}
