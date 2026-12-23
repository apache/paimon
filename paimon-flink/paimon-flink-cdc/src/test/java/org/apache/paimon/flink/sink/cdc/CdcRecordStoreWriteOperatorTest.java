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

package org.apache.paimon.flink.sink.cdc;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.flink.sink.Committable;
import org.apache.paimon.flink.sink.CommittableTypeInfo;
import org.apache.paimon.flink.sink.StoreSinkWrite;
import org.apache.paimon.flink.sink.StoreSinkWriteImpl;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.FileSystemSchemaManager;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.schema.SchemaUtils;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowKind;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.TraceableFileIO;

import org.apache.flink.api.common.ExecutionConfig;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.runtime.state.JavaSerializer;
import org.apache.flink.streaming.util.OneInputStreamOperatorTestHarness;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.time.Duration;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Predicate;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link CdcRecordStoreWriteOperator}. */
public class CdcRecordStoreWriteOperatorTest {

    @TempDir java.nio.file.Path tempDir;

    private Path tablePath;
    private String commitUser;

    @BeforeEach
    public void before() {
        tablePath = new Path(TraceableFileIO.SCHEME + "://" + tempDir.toString());
        commitUser = UUID.randomUUID().toString();
    }

    @AfterEach
    public void after() {
        // assert all connections are closed
        Predicate<Path> pathPredicate = path -> path.toString().contains(tempDir.toString());
        assertThat(TraceableFileIO.openInputStreams(pathPredicate)).isEmpty();
        assertThat(TraceableFileIO.openOutputStreams(pathPredicate)).isEmpty();
    }

    @Test
    @Timeout(30)
    public void testAddColumn() throws Exception {
        RowType rowType =
                RowType.of(
                        new DataType[] {DataTypes.INT(), DataTypes.BIGINT(), DataTypes.STRING()},
                        new String[] {"pt", "k", "v"});

        FileStoreTable table =
                createFileStoreTable(
                        rowType, Collections.singletonList("pt"), Arrays.asList("pt", "k"));
        OneInputStreamOperatorTestHarness<CdcRecord, Committable> harness =
                createTestHarness(table);
        harness.open();

        Runner runner = new Runner(harness);
        Thread t = new Thread(runner);
        t.start();

        // check that records with compatible schema can be processed immediately

        Map<String, String> data = new HashMap<>();
        data.put("pt", "0");
        data.put("k", "1");
        data.put("v", "10");
        CdcRecord expected = new CdcRecord(RowKind.INSERT, data);
        runner.offer(expected);
        CdcRecord actual = runner.take();
        assertThat(actual).isEqualTo(expected);

        data = new HashMap<>();
        data.put("pt", "0");
        data.put("k", "2");
        expected = new CdcRecord(RowKind.INSERT, data);
        runner.offer(expected);
        actual = runner.take();
        assertThat(actual).isEqualTo(expected);

        // check that records with new data should be processed after schema is updated

        data = new HashMap<>();
        data.put("pt", "0");
        data.put("k", "3");
        data.put("v", "30");
        data.put("v2", "300");
        expected = new CdcRecord(RowKind.INSERT, data);
        runner.offer(expected);
        actual = runner.poll(1);
        assertThat(actual).isNull();

        SchemaManager schemaManager = new FileSystemSchemaManager(table.fileIO(), table.location());
        schemaManager.commitChanges(SchemaChange.addColumn("v2", DataTypes.INT()));
        actual = runner.take();
        assertThat(actual).isEqualTo(expected);

        runner.stop();
        t.join();
        harness.close();
    }

    @Test
    @Timeout(30)
    public void testUpdateColumnType() throws Exception {
        RowType rowType =
                RowType.of(
                        new DataType[] {
                            DataTypes.INT(),
                            DataTypes.INT(),
                            DataTypes.FLOAT(),
                            DataTypes.VARCHAR(5),
                            DataTypes.VARBINARY(5)
                        },
                        new String[] {"k", "v1", "v2", "v3", "v4"});

        FileStoreTable table =
                createFileStoreTable(
                        rowType, Collections.emptyList(), Collections.singletonList("k"));
        OneInputStreamOperatorTestHarness<CdcRecord, Committable> harness =
                createTestHarness(table);
        harness.open();

        Runner runner = new Runner(harness);
        Thread t = new Thread(runner);
        t.start();

        // check that records with compatible schema can be processed immediately

        Map<String, String> data = new HashMap<>();
        data.put("k", "1");
        data.put("v1", "10");
        data.put("v2", "0.625");
        data.put("v3", "one");
        data.put("v4", "b_one");
        CdcRecord expected = new CdcRecord(RowKind.INSERT, data);
        runner.offer(expected);
        CdcRecord actual = runner.take();
        assertThat(actual).isEqualTo(expected);

        // check that records with new data should be processed after schema is updated

        // int -> bigint

        data = new HashMap<>();
        data.put("k", "2");
        data.put("v1", "12345678987654321");
        data.put("v2", "0.25");
        expected = new CdcRecord(RowKind.INSERT, data);
        runner.offer(expected);
        actual = runner.poll(1);
        assertThat(actual).isNull();

        SchemaManager schemaManager = new FileSystemSchemaManager(table.fileIO(), table.location());
        schemaManager.commitChanges(SchemaChange.updateColumnType("v1", DataTypes.BIGINT()));
        actual = runner.take();
        assertThat(actual).isEqualTo(expected);

        // float -> double

        data = new HashMap<>();
        data.put("k", "3");
        data.put("v1", "100");
        data.put("v2", "1.0000000000009095");
        expected = new CdcRecord(RowKind.INSERT, data);
        runner.offer(expected);
        actual = runner.poll(1);
        assertThat(actual).isNull();

        schemaManager.commitChanges(SchemaChange.updateColumnType("v2", DataTypes.DOUBLE()));
        actual = runner.take();
        assertThat(actual).isEqualTo(expected);

        // varchar(5) -> varchar(10)

        data = new HashMap<>();
        data.put("k", "4");
        data.put("v1", "40");
        data.put("v3", "long four");
        expected = new CdcRecord(RowKind.INSERT, data);
        runner.offer(expected);
        actual = runner.poll(1);
        assertThat(actual).isNull();

        schemaManager.commitChanges(SchemaChange.updateColumnType("v3", DataTypes.VARCHAR(10)));
        actual = runner.take();
        assertThat(actual).isEqualTo(expected);

        // varbinary(5) -> varbinary(10)

        data = new HashMap<>();
        data.put("k", "5");
        data.put("v1", "50");
        data.put("v4", "long five~");
        expected = new CdcRecord(RowKind.INSERT, data);
        runner.offer(expected);
        actual = runner.poll(1);
        assertThat(actual).isNull();

        schemaManager.commitChanges(SchemaChange.updateColumnType("v4", DataTypes.VARBINARY(10)));
        actual = runner.take();
        assertThat(actual).isEqualTo(expected);

        runner.stop();
        t.join();
        harness.close();
    }

    private static RowType rowTypeWithComplexColumn(DataType complexType) {
        return RowType.of(new DataType[] {DataTypes.INT(), complexType}, new String[] {"k", "v"});
    }

    @Test
    @Timeout(30)
    public void testRejectPartialRetractionThatCannotBeApplied() throws Exception {
        assertRejected(new Options(), "partition key 'region'", true);
        assertRejected(options("sequence.field", "ts"), "sequence field 'ts'", true);
        // With ignore-delete, the aggregation merge engine would add each update to the row.
        assertRejected(
                options("merge-engine", "aggregation"),
                "aggregation.remove-record-on-delete",
                false);
        // partial-update with no sequence group and no remove-record-on-delete must be rejected;
        // the merge engine would throw at compaction time if the delete reached it.
        assertRejected(
                options("merge-engine", "partial-update"),
                "partial-update.remove-record-on-delete",
                true);
        assertRejected(
                options("merge-engine", "partial-update", "fields.ts.sequence-group", "v"),
                "retracts each sequence group",
                true);
        // ignore-delete conflicts with remove-record-on-delete, so it is not suggested.
        assertRejected(
                options(
                        "merge-engine",
                        "partial-update",
                        "partial-update.remove-record-on-delete",
                        "true"),
                "partition key 'region'",
                false);
        // ignore-delete conflicts with remove-record-on-sequence-group, so it is not suggested.
        assertRejected(
                options(
                        "merge-engine",
                        "partial-update",
                        "fields.ts.sequence-group",
                        "v",
                        "partial-update.remove-record-on-sequence-group",
                        "ts"),
                "retracts each sequence group",
                false);
        assertRejected(
                options("merge-engine", "first-row"),
                "first-row merge engine does not accept retractions",
                true);
        // The input changelog would carry NULL for the fields the record lacks.
        assertRejected(
                options("changelog-producer", "input"),
                "'changelog-producer' = 'input' writes the retraction to the changelog without "
                        + "the value of field 'region'",
                true);
        // The NOT NULL check rejects the NULL partition value even with ignore-delete.
        assertRejected(
                createTable(DataTypes.STRING().notNull(), true, new Options()),
                "partition key 'region'",
                false);
        // For deduplicate, the NOT NULL check of a retraction covers only key and sequence fields.
        assertRejected(
                createTable(DataTypes.STRING().notNull(), false, options("sequence.field", "ts")),
                "sequence field 'ts'",
                true);
        // A partition key in the primary key is NOT NULL by default, nullable on request.
        assertRejected(
                createPartitionedTable(Arrays.asList("k", "region"), new Options()),
                "partition key 'region'",
                false);
        assertRejected(
                createPartitionedTable(
                        Arrays.asList("k", "region"), options("primary-key.nullable", "true")),
                "partition key 'region'",
                true);
        // A primary key field other than the document key: NOT NULL by default, nullable on
        // request.
        assertRejected(
                createTable(Arrays.asList("k", "ts"), new Options()),
                "primary key field 'ts'",
                false);
        assertRejected(
                createTable(Arrays.asList("k", "ts"), options("primary-key.nullable", "true")),
                "primary key field 'ts'",
                true);
        // The CDC writer keeps the value a record carries for a generated column, so a NULL
        // generated partition value misses the row even if the column is computed from the key.
        assertRejected(
                createGeneratedRegionTable("CAST(k AS STRING)"), "partition key 'region'", true);
    }

    @Test
    @Timeout(30)
    public void testRefreshesTableOptionsBeforeRejectingPartialRetraction() throws Exception {
        FileStoreTable table = createRegionTable(options("ignore-delete", "false"));
        FileStoreTable withOverride =
                table.copy(Collections.singletonMap("ignore-delete", "false"));
        try (OneInputStreamOperatorTestHarness<CdcRecord, Committable> harness =
                createTestHarness(table)) {
            harness.open();
            table.schemaManager().commitChanges(SchemaChange.setOption("ignore-delete", "true"));

            CdcRecord delete = keyOnlyDelete("k");
            harness.processElement(delete, 1);
            harness.prepareSnapshotPreBarrier(1);
            assertThat(harness.extractOutputValues()).isEmpty();

            assertThatThrownBy(
                            () ->
                                    CdcRecordUtils.refreshTableForPartialRetraction(
                                            delete, withOverride))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("partition key 'region'");
        }
    }

    @Test
    @Timeout(30)
    public void testKeepsRejectingAfterChangelogProducerChanges() throws Exception {
        // The sink picks its write for the changelog producer when the job is built, so a running
        // job must not switch to the new producer.
        FileStoreTable table = createRegionTable(options("changelog-producer", "input"));
        table.schemaManager()
                .commitChanges(SchemaChange.setOption("changelog-producer", "full-compaction"));

        assertThatThrownBy(
                        () ->
                                CdcRecordUtils.refreshTableForPartialRetraction(
                                        keyOnlyDelete("k", "region"), table))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("resubmit the job");

        // The rejection for another field also says why the latest options were not used.
        FileStoreTable lookup = createRegionTable(options("changelog-producer", "lookup"));
        lookup.schemaManager()
                .commitChanges(
                        SchemaChange.setOption("changelog-producer", "full-compaction"),
                        SchemaChange.setOption("ignore-delete", "true"));
        assertThatThrownBy(
                        () ->
                                CdcRecordUtils.refreshTableForPartialRetraction(
                                        keyOnlyDelete("k"), lookup))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("partition key 'region'")
                .hasMessageContaining("'changelog-producer' of table")
                .hasMessageContaining("Resubmit the job");
    }

    @Test
    @Timeout(30)
    public void testRefreshesTableOptionsOnTheCurrentBranch() throws Exception {
        FileStoreTable main = createRegionTable(options("ignore-delete", "false"));
        main.createBranch("cdc");
        FileStoreTable branch = main.switchToBranch("cdc");
        branch.schemaManager().commitChanges(SchemaChange.setOption("ignore-delete", "true"));

        FileStoreTable refreshed =
                CdcRecordUtils.refreshTableForPartialRetraction(keyOnlyDelete("k"), branch);

        assertThat(CoreOptions.branch(refreshed.options())).isEqualTo("cdc");
        assertThat(refreshed.coreOptions().ignoreDelete()).isTrue();
        assertThat(refreshed.schema().id())
                .isEqualTo(refreshed.schemaManager().latest().get().id());
        assertThat(main.schemaManager().latest().get().options())
                .containsEntry("ignore-delete", "false");
    }

    @Test
    @Timeout(30)
    public void testAcceptRetractionsThatCanBeApplied() throws Exception {
        // A full row carries every field, even a NULL one. A key image may include the partition.
        assertAccepted(createRegionTable(new Options()), new CdcRecord(RowKind.DELETE, row()));
        assertAccepted(createRegionTable(new Options()), keyOnlyDelete("k", "region"));
        assertAccepted(createTable(new Options()), keyOnlyDelete("k"));
        assertAccepted(createTable(options("sequence.field", "ts")), keyOnlyDelete("k", "ts"));
        assertAccepted(
                createTable(
                        options(
                                "merge-engine",
                                "aggregation",
                                "aggregation.remove-record-on-delete",
                                "true")),
                keyOnlyDelete("k"));
        assertAccepted(
                createTable(
                        options(
                                "merge-engine",
                                "partial-update",
                                "partial-update.remove-record-on-delete",
                                "true")),
                keyOnlyDelete("k"));
        // A field that the record does not carry is filled the same way for the stored row.
        Map<String, String> withoutRegion = row();
        withoutRegion.remove("region");
        assertAccepted(
                createRegionTable(new Options()),
                CdcRecord.withKnownFields(
                        RowKind.DELETE, withoutRegion, Collections.singleton("k")));
        assertAccepted(
                createGeneratedRegionTable("UPPER(ts)"),
                CdcRecord.withKnownFields(
                        RowKind.DELETE, withoutRegion, Collections.singleton("k")));
        // Retracting has no effect on fields that ignore retractions, as for a full row.
        assertAccepted(
                createTable(
                        options(
                                "merge-engine",
                                "aggregation",
                                "fields.region.ignore-retract",
                                "true",
                                "fields.ts.ignore-retract",
                                "true",
                                "fields.v.ignore-retract",
                                "true")),
                keyOnlyDelete("k"));
        // These changelog producers retract the stored row.
        for (String producer : Arrays.asList("lookup", "full-compaction")) {
            assertAccepted(
                    createTable(options("changelog-producer", producer)), keyOnlyDelete("k"));
        }
        assertAccepted(
                createTable(options("changelog-producer", "input")),
                new CdcRecord(RowKind.DELETE, row()));
        assertAccepted(
                createTable(options("changelog-producer", "input", "ignore-delete", "true")),
                keyOnlyDelete("k"));
        // ignore-delete drops retractions before the merge engine sees them.
        for (String engine : Arrays.asList("deduplicate", "aggregation", "first-row")) {
            assertAccepted(
                    createRegionTable(options("merge-engine", engine, "ignore-delete", "true")),
                    keyOnlyDelete("k"));
        }
    }

    @Test
    @Timeout(30)
    public void testIgnoreDeleteAdviceFollowsTheWriter() throws Exception {
        // Advised: for deduplicate, the writer checks only key and sequence fields of a DELETE.
        assertAccepted(
                createTable(
                        DataTypes.STRING().notNull(),
                        false,
                        options("sequence.field", "ts", "ignore-delete", "true")),
                keyOnlyDelete("k"));
        // Not advised: the writer checks every NOT NULL field of a cross-partition table.
        OneInputStreamOperatorTestHarness<CdcRecord, Committable> harness =
                createTestHarness(
                        createTable(
                                DataTypes.STRING().notNull(),
                                true,
                                options("ignore-delete", "true")));
        harness.open();
        assertThatThrownBy(() -> harness.processElement(keyOnlyDelete("k"), 1))
                .hasStackTraceContaining("Cannot write null to non-null column(region)");
        harness.close();
    }

    @Test
    @Timeout(30)
    public void testDynamicBucketRejectsPartialRetraction() throws Exception {
        Options options = options("sequence.field", "ts");
        options.set(CoreOptions.BUCKET, -1);
        FileStoreTable table = createTable(options);
        try (OneInputStreamOperatorTestHarness<Tuple2<CdcRecord, Integer>, Committable> harness =
                createDynamicBucketTestHarness(table)) {
            harness.open();
            assertThatThrownBy(() -> harness.processElement(Tuple2.of(keyOnlyDelete("k"), 0), 1))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("sequence field 'ts'");
        }
    }

    @Test
    @Timeout(30)
    public void testDynamicBucketRefreshesTableOptionsBeforeRejectingPartialRetraction()
            throws Exception {
        FileStoreTable table =
                createTable(
                        options("bucket", "-1", "sequence.field", "ts", "ignore-delete", "false"));
        try (OneInputStreamOperatorTestHarness<Tuple2<CdcRecord, Integer>, Committable> harness =
                createDynamicBucketTestHarness(table)) {
            harness.open();
            table.schemaManager().commitChanges(SchemaChange.setOption("ignore-delete", "true"));

            harness.processElement(Tuple2.of(keyOnlyDelete("k"), 0), 1);
            harness.prepareSnapshotPreBarrier(1);
            assertThat(harness.extractOutputValues()).isEmpty();
        }
    }

    private OneInputStreamOperatorTestHarness<Tuple2<CdcRecord, Integer>, Committable>
            createDynamicBucketTestHarness(FileStoreTable table) throws Exception {
        CdcDynamicBucketWriteOperator.Factory factory =
                new CdcDynamicBucketWriteOperator.Factory(
                        table, storeSinkWriteProvider(), commitUser);
        OneInputStreamOperatorTestHarness<Tuple2<CdcRecord, Integer>, Committable> harness =
                new OneInputStreamOperatorTestHarness<>(factory, new JavaSerializer<>());
        harness.setup(new CommittableTypeInfo().createSerializer(new ExecutionConfig()));
        return harness;
    }

    private void assertRejected(Options options, String reason, boolean ignoreDeleteHelps)
            throws Exception {
        boolean partitioned = reason.startsWith("partition key");
        assertRejected(
                createTable(DataTypes.STRING(), partitioned, options), reason, ignoreDeleteHelps);
    }

    private void assertRejected(FileStoreTable table, String reason, boolean ignoreDeleteHelps)
            throws Exception {
        OneInputStreamOperatorTestHarness<CdcRecord, Committable> harness =
                createTestHarness(table);
        harness.open();
        try {
            assertThatThrownBy(() -> harness.processElement(keyOnlyDelete("k"), 1))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("carries only fields [k]")
                    .hasMessageContaining(reason)
                    .satisfies(
                            e ->
                                    assertThat(e.getMessage().contains("'ignore-delete' = 'true'"))
                                            .isEqualTo(ignoreDeleteHelps));
        } finally {
            harness.close();
        }
    }

    private void assertAccepted(FileStoreTable table, CdcRecord record) throws Exception {
        OneInputStreamOperatorTestHarness<CdcRecord, Committable> harness =
                createTestHarness(table);
        harness.open();
        harness.processElement(record, 1);
        harness.close();
    }

    private static Options options(String... keyValues) {
        Options options = new Options();
        for (int i = 0; i < keyValues.length; i += 2) {
            options.setString(keyValues[i], keyValues[i + 1]);
        }
        return options;
    }

    private FileStoreTable createGeneratedRegionTable(String expression) throws Exception {
        tablePath = new Path(TraceableFileIO.SCHEME + "://" + tempDir + "/" + UUID.randomUUID());
        return createFileStoreTable(
                new RowType(
                        Arrays.asList(
                                new DataField(0, "k", DataTypes.INT().notNull()),
                                new DataField(
                                        1, "region", DataTypes.STRING(), null, null, expression),
                                new DataField(2, "ts", DataTypes.STRING()),
                                new DataField(3, "v", DataTypes.INT()))),
                Collections.singletonList("region"),
                Collections.singletonList("k"),
                new Options());
    }

    private FileStoreTable createRegionTable(Options options) throws Exception {
        return createTable(DataTypes.STRING(), true, options);
    }

    private FileStoreTable createTable(Options options) throws Exception {
        return createTable(DataTypes.STRING(), false, options);
    }

    private FileStoreTable createPartitionedTable(List<String> primaryKeys, Options options)
            throws Exception {
        tablePath = new Path(TraceableFileIO.SCHEME + "://" + tempDir + "/" + UUID.randomUUID());
        return createFileStoreTable(
                RowType.of(
                        new DataType[] {
                            DataTypes.INT().notNull(),
                            DataTypes.STRING(),
                            DataTypes.STRING(),
                            DataTypes.INT()
                        },
                        new String[] {"k", "region", "ts", "v"}),
                Collections.singletonList("region"),
                primaryKeys,
                options);
    }

    private FileStoreTable createTable(List<String> primaryKeys, Options options) throws Exception {
        tablePath = new Path(TraceableFileIO.SCHEME + "://" + tempDir + "/" + UUID.randomUUID());
        return createFileStoreTable(
                RowType.of(
                        new DataType[] {
                            DataTypes.INT().notNull(),
                            DataTypes.STRING(),
                            DataTypes.STRING(),
                            DataTypes.INT()
                        },
                        new String[] {"k", "region", "ts", "v"}),
                Collections.emptyList(),
                primaryKeys,
                options);
    }

    private FileStoreTable createTable(DataType regionType, boolean partitioned, Options options)
            throws Exception {
        // Each table gets its own path, so one test can create several.
        tablePath = new Path(TraceableFileIO.SCHEME + "://" + tempDir + "/" + UUID.randomUUID());
        return createFileStoreTable(
                RowType.of(
                        new DataType[] {
                            DataTypes.INT().notNull(),
                            regionType,
                            DataTypes.STRING(),
                            DataTypes.INT()
                        },
                        new String[] {"k", "region", "ts", "v"}),
                partitioned ? Collections.singletonList("region") : Collections.emptyList(),
                Collections.singletonList("k"),
                options);
    }

    private static Map<String, String> row() {
        Map<String, String> data = new HashMap<>();
        data.put("k", "1");
        data.put("region", null);
        data.put("ts", null);
        data.put("v", null);
        return data;
    }

    private static CdcRecord keyOnlyDelete(String... knownFields) {
        Map<String, String> data = row();
        if (Arrays.asList(knownFields).contains("region")) {
            data.put("region", "east");
        }
        if (Arrays.asList(knownFields).contains("ts")) {
            data.put("ts", "5");
        }
        return CdcRecord.withKnownFields(
                RowKind.DELETE, data, new HashSet<>(Arrays.asList(knownFields)));
    }

    private CdcRecord recordWithValue(String value) {
        Map<String, String> data = new HashMap<>();
        data.put("k", "1");
        data.put("v", value);
        return new CdcRecord(RowKind.INSERT, data);
    }

    /**
     * A malformed MAP value must reach the corrupt record policy, the same way a malformed value of
     * any other type does, instead of being silently written as an empty map.
     */
    @Test
    @Timeout(30)
    public void testCorruptMapRecordFailsLoudly() throws Exception {
        Options options = new Options();
        options.set(CdcRecordStoreWriteOperator.MAX_RETRY_NUM_TIMES, 1);
        FileStoreTable table =
                createFileStoreTable(
                        rowTypeWithComplexColumn(
                                DataTypes.MAP(DataTypes.STRING(), DataTypes.STRING())),
                        Collections.emptyList(),
                        Collections.singletonList("k"),
                        options);

        OneInputStreamOperatorTestHarness<CdcRecord, Committable> harness =
                createTestHarness(table);
        harness.open();

        assertThatThrownBy(() -> harness.processElement(recordWithValue("{\"a\": "), 1))
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining("Unable to process element. Possibly a corrupt record");

        harness.close();
    }

    /** Same for ROW, which used to blow up later with an obscure error while writing the row. */
    @Test
    @Timeout(30)
    public void testCorruptRowRecordFailsLoudly() throws Exception {
        Options options = new Options();
        options.set(CdcRecordStoreWriteOperator.MAX_RETRY_NUM_TIMES, 1);
        FileStoreTable table =
                createFileStoreTable(
                        rowTypeWithComplexColumn(
                                DataTypes.ROW(
                                        new DataField(2, "f0", DataTypes.STRING()),
                                        new DataField(3, "f1", DataTypes.STRING()))),
                        Collections.emptyList(),
                        Collections.singletonList("k"),
                        options);

        OneInputStreamOperatorTestHarness<CdcRecord, Committable> harness =
                createTestHarness(table);
        harness.open();

        assertThatThrownBy(() -> harness.processElement(recordWithValue("{\"f0\": "), 1))
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining("Unable to process element. Possibly a corrupt record");

        harness.close();
    }

    /**
     * With {@code cdc.skip-corrupt-record} the record must be dropped entirely, rather than written
     * with an empty map in place of the value that failed to parse.
     */
    @Test
    @Timeout(30)
    public void testSkipCorruptMapRecord() throws Exception {
        Options options = new Options();
        options.set(CdcRecordStoreWriteOperator.MAX_RETRY_NUM_TIMES, 1);
        options.set(CdcRecordStoreWriteOperator.SKIP_CORRUPT_RECORD, true);
        FileStoreTable table =
                createFileStoreTable(
                        rowTypeWithComplexColumn(
                                DataTypes.MAP(DataTypes.STRING(), DataTypes.STRING())),
                        Collections.emptyList(),
                        Collections.singletonList("k"),
                        options);

        OneInputStreamOperatorTestHarness<CdcRecord, Committable> harness =
                createTestHarness(table);
        harness.open();

        harness.processElement(recordWithValue("{\"a\": "), 1);
        harness.prepareSnapshotPreBarrier(1);

        assertThat(harness.extractOutputValues())
                .allSatisfy(
                        committable ->
                                assertThat(
                                                ((CommitMessageImpl) committable.commitMessage())
                                                        .newFilesIncrement()
                                                        .newFiles())
                                        .isEmpty());

        harness.close();
    }

    private OneInputStreamOperatorTestHarness<CdcRecord, Committable> createTestHarness(
            FileStoreTable table) throws Exception {
        CdcRecordStoreWriteOperator.Factory operatorFactory =
                new CdcRecordStoreWriteOperator.Factory(
                        table, storeSinkWriteProvider(), commitUser);
        TypeSerializer<CdcRecord> inputSerializer = new JavaSerializer<>();
        TypeSerializer<Committable> outputSerializer =
                new CommittableTypeInfo().createSerializer(new ExecutionConfig());
        OneInputStreamOperatorTestHarness<CdcRecord, Committable> harness =
                new OneInputStreamOperatorTestHarness<>(operatorFactory, inputSerializer);
        harness.setup(outputSerializer);
        return harness;
    }

    private static StoreSinkWrite.Provider storeSinkWriteProvider() {
        return (t, commitUser, state, ioManager, memoryPoolFactory, metricGroup) ->
                new StoreSinkWriteImpl(
                        t,
                        commitUser,
                        state,
                        ioManager,
                        false,
                        false,
                        true,
                        memoryPoolFactory,
                        metricGroup);
    }

    private FileStoreTable createFileStoreTable(
            RowType rowType, List<String> partitions, List<String> primaryKeys) throws Exception {
        return createFileStoreTable(rowType, partitions, primaryKeys, new Options());
    }

    private FileStoreTable createFileStoreTable(
            RowType rowType,
            List<String> partitions,
            List<String> primaryKeys,
            Options extraOptions)
            throws Exception {
        Options conf = new Options();
        conf.set(CdcRecordStoreWriteOperator.RETRY_SLEEP_TIME, Duration.ofMillis(10));
        conf.set(CoreOptions.BUCKET, 1);
        extraOptions.toMap().forEach(conf::set);

        TableSchema tableSchema =
                SchemaUtils.forceCommit(
                        new FileSystemSchemaManager(LocalFileIO.create(), tablePath),
                        new Schema(rowType.getFields(), partitions, primaryKeys, conf.toMap(), ""));
        return FileStoreTableFactory.create(LocalFileIO.create(), tablePath, tableSchema);
    }

    private static class Runner implements Runnable {

        private final OneInputStreamOperatorTestHarness<CdcRecord, Committable> harness;
        private final BlockingQueue<CdcRecord> toProcess = new LinkedBlockingQueue<>();
        private final BlockingQueue<CdcRecord> processed = new LinkedBlockingQueue<>();
        private final AtomicBoolean running = new AtomicBoolean(true);

        private Runner(OneInputStreamOperatorTestHarness<CdcRecord, Committable> harness) {
            this.harness = harness;
        }

        private void offer(CdcRecord record) {
            toProcess.offer(record);
        }

        private CdcRecord take() throws Exception {
            return processed.take();
        }

        private CdcRecord poll(long seconds) throws Exception {
            return processed.poll(seconds, TimeUnit.SECONDS);
        }

        private void stop() {
            running.set(false);
        }

        @Override
        public void run() {
            long timestamp = 0;
            try {
                while (running.get()) {
                    if (toProcess.isEmpty()) {
                        Thread.sleep(10);
                        continue;
                    }

                    CdcRecord record = toProcess.poll();
                    harness.processElement(record, ++timestamp);
                    processed.offer(record);
                }
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        }
    }
}
