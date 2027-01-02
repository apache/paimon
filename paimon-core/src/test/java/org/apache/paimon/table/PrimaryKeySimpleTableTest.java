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
import org.apache.paimon.CoreOptions.ChangelogProducer;
import org.apache.paimon.KeyValue;
import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.TableQueryAuthResult;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericMap;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalArray;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.disk.IOManagerImpl;
import org.apache.paimon.fs.FileIOFinder;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.io.BundleRecords;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.manifest.ManifestFileMeta;
import org.apache.paimon.metrics.TestMetricRegistry;
import org.apache.paimon.operation.AbstractFileStoreWrite;
import org.apache.paimon.operation.FileStoreScan;
import org.apache.paimon.operation.metrics.PartialLookupMetrics;
import org.apache.paimon.options.MemorySize;
import org.apache.paimon.options.Options;
import org.apache.paimon.postpone.PostponeBucketFileStoreWrite;
import org.apache.paimon.postpone.PostponeBucketWriter;
import org.apache.paimon.predicate.FieldRef;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.predicate.TopN;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.schema.FileSystemSchemaManager;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.schema.SchemaUtils;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.query.LocalTableQuery;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.sink.InnerTableCommit;
import org.apache.paimon.table.sink.PostponeFixedBucketWriteBuilder;
import org.apache.paimon.table.sink.StreamTableCommit;
import org.apache.paimon.table.sink.StreamTableWrite;
import org.apache.paimon.table.sink.StreamWriteBuilder;
import org.apache.paimon.table.sink.TableWriteImpl;
import org.apache.paimon.table.sink.WriteSelector;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.DeletionFile;
import org.apache.paimon.table.source.InnerTableRead;
import org.apache.paimon.table.source.QueryAuthSplit;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.ScanMode;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.table.source.StreamTableScan;
import org.apache.paimon.table.source.TableRead;
import org.apache.paimon.table.source.TableScan;
import org.apache.paimon.table.source.snapshot.SnapshotReader;
import org.apache.paimon.table.system.AuditLogTable;
import org.apache.paimon.table.system.FileMonitorTable;
import org.apache.paimon.table.system.ReadOptimizedTable;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowKind;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.ChangelogManager;
import org.apache.paimon.utils.JsonSerdeUtil;
import org.apache.paimon.utils.Pair;
import org.apache.paimon.utils.RoaringBitmap32;

import org.apache.commons.math3.random.RandomDataGenerator;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Random;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static java.util.Collections.singletonList;
import static java.util.Collections.singletonMap;
import static org.apache.paimon.CoreOptions.BUCKET;
import static org.apache.paimon.CoreOptions.CHANGELOG_FILE_FORMAT;
import static org.apache.paimon.CoreOptions.CHANGELOG_FILE_STATS_MODE;
import static org.apache.paimon.CoreOptions.CHANGELOG_NUM_RETAINED_MAX;
import static org.apache.paimon.CoreOptions.CHANGELOG_NUM_RETAINED_MIN;
import static org.apache.paimon.CoreOptions.CHANGELOG_PRODUCER;
import static org.apache.paimon.CoreOptions.ChangelogProducer.LOOKUP;
import static org.apache.paimon.CoreOptions.DELETION_VECTORS_ENABLED;
import static org.apache.paimon.CoreOptions.FILE_FORMAT;
import static org.apache.paimon.CoreOptions.FILE_FORMAT_PARQUET;
import static org.apache.paimon.CoreOptions.FILE_FORMAT_PER_LEVEL;
import static org.apache.paimon.CoreOptions.MERGE_ENGINE;
import static org.apache.paimon.CoreOptions.METADATA_STATS_MODE;
import static org.apache.paimon.CoreOptions.METADATA_STATS_MODE_PER_LEVEL;
import static org.apache.paimon.CoreOptions.MergeEngine;
import static org.apache.paimon.CoreOptions.MergeEngine.AGGREGATE;
import static org.apache.paimon.CoreOptions.MergeEngine.DEDUPLICATE;
import static org.apache.paimon.CoreOptions.MergeEngine.FIRST_ROW;
import static org.apache.paimon.CoreOptions.MergeEngine.PARTIAL_UPDATE;
import static org.apache.paimon.CoreOptions.PARTIAL_UPDATE_REMOVE_RECORD_ON_SEQUENCE_GROUP;
import static org.apache.paimon.CoreOptions.PRIMARY_KEY_NULLABLE;
import static org.apache.paimon.CoreOptions.SNAPSHOT_EXPIRE_LIMIT;
import static org.apache.paimon.CoreOptions.SOURCE_SPLIT_OPEN_FILE_COST;
import static org.apache.paimon.CoreOptions.SOURCE_SPLIT_TARGET_SIZE;
import static org.apache.paimon.CoreOptions.TARGET_FILE_SIZE;
import static org.apache.paimon.Snapshot.CommitKind.COMPACT;
import static org.apache.paimon.data.DataFormatTestUtil.internalRowToString;
import static org.apache.paimon.io.DataFileTestUtils.row;
import static org.apache.paimon.predicate.PredicateBuilder.and;
import static org.apache.paimon.predicate.SortValue.NullOrdering.NULLS_LAST;
import static org.apache.paimon.predicate.SortValue.SortDirection.ASCENDING;
import static org.apache.paimon.predicate.SortValue.SortDirection.DESCENDING;
import static org.apache.paimon.table.SpecialFields.KEY_FIELD_PREFIX;
import static org.apache.paimon.testutils.assertj.PaimonAssertions.anyCauseMatches;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests for {@link PrimaryKeyFileStoreTable}. */
public class PrimaryKeySimpleTableTest extends SimpleTableTestBase {

    private static Stream<Arguments> mergeMapTimestampTypes() {
        Map<DataType, Object> timestamps = new HashMap<>();
        timestamps.put(DataTypes.STRING(), BinaryString.fromString("100"));
        timestamps.put(DataTypes.BIGINT(), Long.MAX_VALUE);
        timestamps.put(DataTypes.TIMESTAMP(9), Timestamp.fromEpochMillis(0, 1));
        timestamps.put(
                DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(9), Timestamp.fromEpochMillis(0, 1));
        return timestamps.entrySet().stream()
                .flatMap(
                        entry ->
                                Stream.of(
                                        Arguments.of(
                                                false, false, entry.getKey(), entry.getValue()),
                                        Arguments.of(false, true, entry.getKey(), entry.getValue()),
                                        Arguments.of(true, false, entry.getKey(), entry.getValue()),
                                        Arguments.of(
                                                true, true, entry.getKey(), entry.getValue())));
    }

    @ParameterizedTest
    @MethodSource("mergeMapTimestampTypes")
    public void testMergeMapOverwriteOnEqualTs(
            boolean partialUpdate, boolean overwrite, DataType tsType, Object ts) throws Exception {
        RowType rowType =
                RowType.of(
                        new DataType[] {
                            DataTypes.INT(),
                            DataTypes.INT(),
                            DataTypes.MAP(
                                    DataTypes.STRING(),
                                    DataTypes.ROW(
                                            DataTypes.FIELD(4, "v", DataTypes.STRING()),
                                            DataTypes.FIELD(5, "ts", tsType))),
                            DataTypes.BIGINT()
                        },
                        new String[] {"pt", "a", "attrs", "seq"});
        FileStoreTable table =
                createFileStoreTable(
                        conf -> {
                            conf.set(MERGE_ENGINE, partialUpdate ? PARTIAL_UPDATE : AGGREGATE);
                            conf.set(CoreOptions.NUM_SORTED_RUNS_COMPACTION_TRIGGER, 3);
                            conf.set("fields.attrs.aggregate-function", "merge_map_with_keytime");
                            conf.set(
                                    "fields.attrs." + CoreOptions.MERGE_MAP_OVERWRITE_ON_EQUAL_TS,
                                    String.valueOf(overwrite));
                            if (partialUpdate) {
                                conf.set("fields.seq.sequence-group", "attrs");
                            } else {
                                conf.set("fields.seq.aggregate-function", "max");
                            }
                        },
                        rowType);
        Function<String, GenericMap> attrs =
                value ->
                        new GenericMap(
                                Collections.singletonMap(
                                        BinaryString.fromString("k"),
                                        GenericRow.of(BinaryString.fromString(value), ts)));
        Function<InternalRow, String> value =
                row -> row.getMap(2).valueArray().getRow(0, 2).getString(0).toString();
        try (StreamTableWrite write = table.newWrite(commitUser);
                StreamTableCommit commit = table.newCommit(commitUser)) {
            write.write(GenericRow.of(1, 1, attrs.apply("buffer-old"), 1L));
            write.write(GenericRow.of(1, 1, attrs.apply("buffer-new"), 2L));
            commit.commit(0, write.prepareCommit(false, 0));
            assertThat(getResult(table.newRead(), table.newScan().plan().splits(), value))
                    .containsExactly(overwrite ? "buffer-new" : "buffer-old");
            write.write(GenericRow.of(1, 1, attrs.apply("file-new"), 3L));
            commit.commit(1, write.prepareCommit(false, 1));
            String expected = overwrite ? "file-new" : "buffer-old";
            assertThat(getResult(table.newRead(), table.newScan().plan().splits(), value))
                    .containsExactly(expected);
            write.compact(binaryRow(1), 0, true);
            commit.commit(2, write.prepareCommit(true, 2));
            assertThat(getResult(table.newRead(), table.newScan().plan().splits(), value))
                    .containsExactly(expected);
        }
    }

    @Test
    public void testNullablePrimaryKey() throws Exception {
        FileStoreTable table =
                createFileStoreTable(
                        options -> {
                            options.set(BUCKET, 3);
                            options.set(PRIMARY_KEY_NULLABLE, true);
                        });
        assertThat(table.rowType().getTypeAt(0).isNullable()).isTrue();
        assertThat(table.rowType().getTypeAt(1).isNullable()).isTrue();

        try (StreamTableWrite write = table.newWrite(commitUser);
                StreamTableCommit commit = table.newCommit(commitUser)) {
            write.write(rowData(null, 1, 10L));
            write.write(rowData(1, null, 20L));
            write.write(rowData(null, null, 30L));
            commit.commit(0, write.prepareCommit(true, 0));

            write.write(rowData(null, 1, 11L));
            write.write(rowData(1, null, 21L));
            write.write(rowData(null, null, 31L));
            write.write(rowData(1, 2, 22L));
            commit.commit(1, write.prepareCommit(true, 1));
        }

        Function<InternalRow, String> toString =
                row ->
                        (row.isNullAt(0) ? "null" : String.valueOf(row.getInt(0)))
                                + "|"
                                + (row.isNullAt(1) ? "null" : String.valueOf(row.getInt(1)))
                                + "|"
                                + row.getLong(2);
        assertThat(
                        getResult(
                                table.newRead(),
                                toSplits(table.newSnapshotReader().read().dataSplits()),
                                toString))
                .containsExactlyInAnyOrder("null|null|31", "null|1|11", "1|null|21", "1|2|22");

        List<DataSplit> splits = table.newSnapshotReader().read().dataSplits();
        BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = writeBuilder.newWrite();
                BatchTableCommit commit = writeBuilder.newCommit()) {
            for (DataSplit split : splits) {
                write.compact(split.partition(), split.bucket(), true);
            }
            commit.commit(write.prepareCommit());
        }
        assertThat(
                        getResult(
                                table.newRead(),
                                toSplits(table.newSnapshotReader().read().dataSplits()),
                                toString))
                .containsExactlyInAnyOrder("null|null|31", "null|1|11", "1|null|21", "1|2|22");

        try (StreamTableWrite write = table.newWrite(commitUser);
                StreamTableCommit commit = table.newCommit(commitUser)) {
            write.write(rowDataWithKind(RowKind.DELETE, null, 1, 0L));
            write.write(rowDataWithKind(RowKind.DELETE, 1, null, 0L));
            write.write(rowDataWithKind(RowKind.DELETE, null, null, 0L));
            commit.commit(2, write.prepareCommit(true, 2));
        }
        assertThat(
                        getResult(
                                table.newRead(),
                                toSplits(table.newSnapshotReader().read().dataSplits()),
                                toString))
                .containsExactly("1|2|22");
    }

    @Test
    public void testPostponeBucketWithManyPartitions() throws Exception {
        FileStoreTable table =
                createFileStoreTable(options -> options.set(BUCKET, BucketMode.POSTPONE_BUCKET));

        BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = writeBuilder.newWrite();
                BatchTableCommit commit = writeBuilder.newCommit()) {
            write.withIOManager(new IOManagerImpl(tempDir.toString()));
            for (int i = 0; i < 100; i++) {
                write.write(rowData(i, i, (long) i));
            }

            for (Map<Integer, AbstractFileStoreWrite.WriterContainer<KeyValue>> bucketWriters :
                    ((PostponeBucketFileStoreWrite) ((TableWriteImpl<?>) write).getWrite())
                            .writers()
                            .values()) {
                for (AbstractFileStoreWrite.WriterContainer<KeyValue> writerContainer :
                        bucketWriters.values()) {
                    PostponeBucketWriter writer = (PostponeBucketWriter) writerContainer.writer;
                    assertThat(writer.useBufferedSinkWriter()).isTrue();
                }
            }
            commit.commit(write.prepareCommit());
        }

        Snapshot snapshot = table.latestSnapshot().get();
        ManifestFileMeta manifest =
                table.manifestListReader().read(snapshot.deltaManifestList()).get(0);
        List<ManifestEntry> entries = table.manifestFileReader().read(manifest.fileName());
        assertThat(entries.size()).isEqualTo(100);
    }

    @Test
    public void testPostponeBucket() throws Exception {
        FileStoreTable table =
                createFileStoreTable(options -> options.set(BUCKET, BucketMode.POSTPONE_BUCKET));

        BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = writeBuilder.newWrite();
                BatchTableCommit commit = writeBuilder.newCommit()) {
            write.write(rowData(0, 0, 0L));
            commit.commit(write.prepareCommit());
        }

        Snapshot snapshot = table.latestSnapshot().get();
        ManifestFileMeta manifest =
                table.manifestListReader().read(snapshot.deltaManifestList()).get(0);
        ManifestEntry entry = table.manifestFileReader().read(manifest.fileName()).get(0);
        assertThat(entry.bucket()).isEqualTo(BucketMode.POSTPONE_BUCKET);

        DataFileMeta file = entry.file();
        assertThat(file.fileName()).endsWith(".avro");
        assertThat(file.level()).isEqualTo(0);
        assertThat(file.valueStatsCols()).isEmpty();
    }

    @Test
    public void testPostponeFixedBucketWriteBuilder() throws Exception {
        FileStoreTable table =
                createFileStoreTable(options -> options.set(BUCKET, BucketMode.POSTPONE_BUCKET));
        PostponeFixedBucketWriteBuilder builder = table.newPostponeFixedBucketWriteBuilder();

        List<CommitMessage> conflictingMessages = new ArrayList<>();
        try (TableWriteImpl<?> write = builder.newWrite()) {
            write.writeAndReturn(rowData(1, 1, 1L), 0, 2);
            conflictingMessages.addAll(write.prepareCommit());
        }
        try (TableWriteImpl<?> write = builder.newWrite()) {
            write.writeAndReturn(rowData(1, 2, 2L), 1, 3);
            conflictingMessages.addAll(write.prepareCommit());
        }
        try (BatchTableCommit commit = builder.newCommit()) {
            assertThatThrownBy(() -> commit.commit(conflictingMessages))
                    .hasMessageContaining("new bucket num 3")
                    .hasMessageContaining("previous bucket num is 2");
        }
        assertThat(table.latestSnapshot()).isEmpty();

        List<CommitMessage> messages;
        try (TableWriteImpl<?> write = builder.newWrite();
                BatchTableCommit commit = builder.newCommit()) {
            assertThatThrownBy(() -> write.writeAndReturn(rowData(1, 1, 1L), 0, 0))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("must be positive");
            assertThatThrownBy(() -> write.writeAndReturn(rowData(1, 1, 1L), 2, 2))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("out of range");
            write.writeAndReturn(rowData(1, 1, 1L), 0, 2);
            assertThatThrownBy(() -> write.writeAndReturn(rowData(1, 3, 3L), 1, 3))
                    .hasMessageContaining("new bucket num 3")
                    .hasMessageContaining("previous bucket num is 2");
            write.writeAndReturn(rowData(2, 2, 2L), 2, 3);
            messages = write.prepareCommit();
            assertThat(messages)
                    .extracting(message -> ((CommitMessageImpl) message).totalBuckets())
                    .containsExactlyInAnyOrder(2, 3);
            commit.commit(messages);
        }

        assertThat(PostponeUtils.getKnownNumBuckets(table))
                .containsEntry(binaryRow(1), 2)
                .containsEntry(binaryRow(2), 3);

        try (TableWriteImpl<?> write = builder.newWrite()) {
            assertThatThrownBy(() -> write.writeAndReturn(rowData(1, 3, 3L), 0, 3))
                    .hasMessageContaining("new bucket num 3")
                    .hasMessageContaining("previous bucket num is 2");
        }
    }

    @ParameterizedTest(name = "format-{0}")
    @ValueSource(strings = {"avro", "parquet"})
    public void testStatsModePerLevel(String format) throws Exception {
        FileStoreTable table =
                createFileStoreTable(
                        options -> {
                            options.set(FILE_FORMAT, format);
                            options.set(METADATA_STATS_MODE_PER_LEVEL, singletonMap("0", "none"));
                        });

        BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();

        // first write
        try (BatchTableWrite write = writeBuilder.newWrite();
                BatchTableCommit commit = writeBuilder.newCommit()) {
            write.write(rowData(0, 0, 0L));
            commit.commit(write.prepareCommit());
        }

        // assert level 0
        DataSplit split = (DataSplit) table.newScan().plan().splits().get(0);
        DataFileMeta file = split.dataFiles().get(0);
        assertThat(file.level()).isEqualTo(0);
        assertThat(file.valueStatsCols()).isEmpty();

        // second write
        try (BatchTableWrite write = writeBuilder.newWrite();
                BatchTableCommit commit = writeBuilder.newCommit()) {
            write.write(rowData(0, 0, 0L));
            commit.commit(write.prepareCommit());
        }

        // compact
        try (BatchTableWrite write = writeBuilder.newWrite();
                BatchTableCommit commit = writeBuilder.newCommit()) {
            write.compact(split.partition(), split.bucket(), true);
            commit.commit(write.prepareCommit());
        }

        // assert level 5
        file = ((DataSplit) table.newScan().plan().splits().get(0)).dataFiles().get(0);
        assertThat(file.level()).isEqualTo(5);
        assertThat(file.valueStats().maxValues().getFieldCount()).isGreaterThan(4);

        if (file.valueStatsCols() == null) {
            int expectedFieldCount = table.schema().fields().size();
            int actualFieldCount = file.valueStats().minValues().getFieldCount();
            assertThat(actualFieldCount)
                    .as(
                            "When value_stats_cols is null, value_stats field count should match table.fields count. "
                                    + "This ensures value_stats does NOT contain system fields.")
                    .isEqualTo(expectedFieldCount);
        } else {
            for (String fieldName : Objects.requireNonNull(file.valueStatsCols())) {
                boolean isSystemField =
                        fieldName.startsWith(KEY_FIELD_PREFIX)
                                || SpecialFields.isSystemField(fieldName);
                assertThat(isSystemField)
                        .as("value_stats_cols should NOT contain system field: " + fieldName)
                        .isFalse();
            }
            assertThat(file.valueStats().minValues().getFieldCount())
                    .as("value_stats field count should match value_stats_cols size")
                    .isEqualTo(Objects.requireNonNull(file.valueStatsCols()).size());
        }

        assertThat(file.valueStats().minValues().getFieldCount())
                .isEqualTo(file.valueStats().maxValues().getFieldCount());
        assertThat(file.valueStats().nullCounts().size())
                .isEqualTo(file.valueStats().minValues().getFieldCount());
    }

    @Test
    public void testMultipleWriters() throws Exception {
        WriteSelector selector =
                createFileStoreTable(options -> options.set("bucket", "5"))
                        .newBatchWriteBuilder()
                        .newWriteSelector()
                        .orElse(null);
        assertThat(selector).isNotNull();
        assertThat(selector.select(rowData(1, 1, 2L), 3)).isEqualTo(1);
        assertThat(selector.select(rowData(1, 3, 4L), 3)).isEqualTo(1);
        assertThat(selector.select(rowData(1, 5, 6L), 3)).isEqualTo(2);
    }

    @Test
    public void testAsyncReader() throws Exception {
        FileStoreTable table = createFileStoreTable();
        table = table.copy(singletonMap(CoreOptions.FILE_READER_ASYNC_THRESHOLD.key(), "1 b"));

        Map<Integer, GenericRow> rows = new HashMap<>();
        for (int i = 0; i < 20; i++) {
            BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
            BatchTableWrite write = writeBuilder.newWrite();
            BatchTableCommit commit = writeBuilder.newCommit();
            for (int j = 0; j < 1000; j++) {
                GenericRow row = rowData(1, i * j, 100L * i * j);
                rows.put(row.getInt(1), row);
                write.write(row);
            }
            commit.commit(write.prepareCommit());
            write.close();
            commit.close();
        }

        ReadBuilder readBuilder = table.newReadBuilder();
        List<Split> splits = toSplits(table.newSnapshotReader().read().dataSplits());
        TableRead read = readBuilder.newRead();

        Function<InternalRow, String> toString =
                r -> r.getInt(0) + "|" + r.getInt(1) + "|" + r.getLong(2);
        String[] expected =
                rows.values().stream()
                        .sorted(Comparator.comparingInt(o -> o.getInt(1)))
                        .map(toString)
                        .toArray(String[]::new);
        assertThat(getResult(read, splits, toString)).containsExactly(expected);
    }

    @Test
    public void testBatchWriteBuilder() throws Exception {
        FileStoreTable table = createFileStoreTable();
        BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
        BatchTableWrite write = writeBuilder.newWrite();
        BatchTableCommit commit = writeBuilder.newCommit();
        write.write(rowData(1, 10, 100L));
        write.write(rowData(1, 11, 101L));
        commit.commit(write.prepareCommit());

        assertThatThrownBy(write::prepareCommit)
                .hasMessageContaining("BatchTableWrite only support one-time committing");
        assertThatThrownBy(() -> commit.commit(Collections.emptyList()))
                .hasMessageContaining("BatchTableCommit only support one-time committing");

        write.close();
        commit.close();

        ReadBuilder readBuilder = table.newReadBuilder();
        List<Split> splits = toSplits(table.newSnapshotReader().read().dataSplits());
        TableRead read = readBuilder.newRead();
        assertThat(getResult(read, splits, BATCH_ROW_TO_STRING))
                .isEqualTo(
                        Arrays.asList(
                                "1|10|100|binary|varbinary|mapKey:mapVal|multiset",
                                "1|11|101|binary|varbinary|mapKey:mapVal|multiset"));
    }

    @Test
    public void testBatchRecordsWrite() throws Exception {
        FileStoreTable table = createFileStoreTable();

        List<InternalRow> list = new ArrayList<>();
        for (int i = 0; i < 1000; i++) {
            list.add(rowData(i, 10, 100L));
        }

        BatchTableWrite write = table.newBatchWriteBuilder().newWrite();

        write.writeBundle(
                binaryRow(1),
                0,
                new BundleRecords() {
                    @Override
                    public long rowCount() {
                        return 1000;
                    }

                    @Override
                    public Iterator<InternalRow> iterator() {
                        return list.iterator();
                    }
                });

        List<CommitMessage> commitMessages = write.prepareCommit();

        table.newBatchWriteBuilder().newCommit().commit(commitMessages);

        List<Split> splits = toSplits(table.newSnapshotReader().read().dataSplits());
        TableRead read = table.newRead();
        AtomicInteger i = new AtomicInteger(0);
        read.createReader(splits)
                .forEachRemaining(
                        r -> {
                            i.incrementAndGet();
                            assertThat(r.getInt(1)).isEqualTo(10);
                            assertThat(r.getLong(2)).isEqualTo(100);
                        });
        Assertions.assertThat(i.get()).isEqualTo(1000);
    }

    @Test
    public void testSequenceField() throws Exception {
        FileStoreTable table =
                createFileStoreTable(conf -> conf.set(CoreOptions.SEQUENCE_FIELD, "b"));
        StreamTableWrite write = table.newWrite(commitUser);
        StreamTableCommit commit = table.newCommit(commitUser);
        write.write(rowData(1, 10, 200L));
        write.write(rowData(1, 10, 100L));
        write.write(rowData(1, 11, 101L));
        commit.commit(0, write.prepareCommit(true, 0));
        write.write(rowData(1, 11, 55L));
        commit.commit(1, write.prepareCommit(true, 1));
        write.close();
        commit.close();

        List<Split> splits = table.newSnapshotReader().read().splits();
        InnerTableRead read = table.newRead();
        Function<InternalRow, String> toString = BATCH_ROW_TO_STRING;
        assertThat(getResult(read, splits, binaryRow(1), 0, toString))
                .isEqualTo(
                        Arrays.asList(
                                "1|10|200|binary|varbinary|mapKey:mapVal|multiset",
                                "1|11|101|binary|varbinary|mapKey:mapVal|multiset"));

        // verify projection with sequence field

        // read with sequence field
        read = read.withProjection(new int[] {2, 1});
        toString = r -> r.getLong(0) + "|" + r.getInt(1);
        assertThat(getResult(read, splits, binaryRow(1), 0, toString))
                .isEqualTo(Arrays.asList("200|10", "101|11"));

        // read without sequence field
        read = read.withProjection(new int[] {1, 0});
        toString = r -> r.getInt(0) + "|" + r.getInt(1);
        assertThat(getResult(read, splits, binaryRow(1), 0, toString))
                .isEqualTo(Arrays.asList("10|1", "11|1"));
    }

    @Test
    public void testBatchReadWrite() throws Exception {
        writeData();
        FileStoreTable table = createFileStoreTable();

        List<Split> splits = toSplits(table.newSnapshotReader().read().dataSplits());
        TableRead read = table.newRead();
        assertThat(getResult(read, splits, binaryRow(1), 0, BATCH_ROW_TO_STRING))
                .isEqualTo(
                        Collections.singletonList(
                                "1|10|1000|binary|varbinary|mapKey:mapVal|multiset"));
        assertThat(getResult(read, splits, binaryRow(2), 0, BATCH_ROW_TO_STRING))
                .isEqualTo(
                        Arrays.asList(
                                "2|21|20001|binary|varbinary|mapKey:mapVal|multiset",
                                "2|22|202|binary|varbinary|mapKey:mapVal|multiset"));
    }

    @Test
    public void testExecuteFilterWithUnprojectedValue() throws Exception {
        writeData();
        FileStoreTable table = createFileStoreTable();
        List<Split> splits = toSplits(table.newSnapshotReader().read().dataSplits());
        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        TableRead read =
                table.newRead()
                        .withReadType(table.rowType().project(new int[] {1, 0}))
                        .withFilter(builder.equal(2, 20001L))
                        .executeFilter();
        Function<InternalRow, String> toString =
                row -> {
                    assertThat(row.getFieldCount()).isEqualTo(2);
                    return row.getInt(0) + "|" + row.getInt(1);
                };
        assertThat(getResult(read, splits, toString)).containsExactly("21|2");
        // The old value of the same primary key must not survive merge and filtering.
        read =
                table.newRead()
                        .withReadType(table.rowType().project(new int[] {1, 0}))
                        .withFilter(builder.equal(2, 201L))
                        .executeFilter();
        assertThat(getResult(read, splits, toString)).isEmpty();
    }

    @Test
    public void testBranchBatchReadWrite() throws Exception {
        FileStoreTable table = createFileStoreTable();
        generateBranch(table);
        FileStoreTable tableBranch = createBranchTable(BRANCH_NAME);
        writeBranchData(tableBranch);
        List<Split> splits = toSplits(tableBranch.newSnapshotReader().read().dataSplits());
        TableRead read = tableBranch.newRead();
        assertThat(getResult(read, splits, binaryRow(1), 0, BATCH_ROW_TO_STRING))
                .isEqualTo(
                        Collections.singletonList(
                                "1|10|1000|binary|varbinary|mapKey:mapVal|multiset"));
        assertThat(getResult(read, splits, binaryRow(2), 0, BATCH_ROW_TO_STRING))
                .isEqualTo(
                        Arrays.asList(
                                "2|21|20001|binary|varbinary|mapKey:mapVal|multiset",
                                "2|22|202|binary|varbinary|mapKey:mapVal|multiset"));
    }

    @Test
    public void testBatchProjection() throws Exception {
        writeData();
        FileStoreTable table = createFileStoreTable();

        List<Split> splits = toSplits(table.newSnapshotReader().read().dataSplits());
        TableRead read = table.newRead().withProjection(PROJECTION);
        assertThat(getResult(read, splits, binaryRow(1), 0, BATCH_PROJECTED_ROW_TO_STRING))
                .isEqualTo(Collections.singletonList("1000|10"));
        assertThat(getResult(read, splits, binaryRow(2), 0, BATCH_PROJECTED_ROW_TO_STRING))
                .isEqualTo(Arrays.asList("20001|21", "202|22"));
    }

    @Test
    public void testBatchProjectionWithLookupSpill() throws Exception {
        RowType rowType =
                DataTypes.ROW(
                        DataTypes.FIELD(0, "pt", DataTypes.INT()),
                        DataTypes.FIELD(1, "a", DataTypes.INT()),
                        DataTypes.FIELD(2, "payload", DataTypes.INT()),
                        DataTypes.FIELD(3, "items", DataTypes.ARRAY(DataTypes.INT())));
        FileStoreTable table =
                createFileStoreTable(
                        options -> {
                            options.set(FILE_FORMAT, "avro");
                            options.set(CHANGELOG_PRODUCER, LOOKUP);
                            options.set(CoreOptions.WRITE_ONLY, true);
                            options.set(CoreOptions.LOOKUP_MERGE_RECORDS_THRESHOLD, 1);
                        },
                        rowType);

        try (IOManager ioManager = new IOManagerImpl(tempDir.toString())) {
            try (StreamTableWrite write = table.newWrite(commitUser).withIOManager(ioManager);
                    StreamTableCommit commit = table.newCommit(commitUser)) {
                write.write(GenericRow.of(1, 10, 100, new GenericArray(new int[] {1, 2})));
                commit.commit(0, write.prepareCommit(true, 0));
                write.write(GenericRow.of(1, 10, 200, new GenericArray(new int[] {3, 4})));
                commit.commit(1, write.prepareCommit(true, 1));
            }

            ReadBuilder readBuilder =
                    table.newReadBuilder().withReadType(rowType.project("pt", "a", "payload"));
            List<Split> splits = readBuilder.newScan().plan().splits();
            assertThat(splits).hasSize(1);
            assertThat(((DataSplit) splits.get(0)).dataFiles()).hasSize(2);

            List<String> result = new ArrayList<>();
            try (RecordReader<InternalRow> reader =
                    readBuilder.newRead().withIOManager(ioManager).createReader(splits.get(0))) {
                reader.forEachRemaining(
                        row ->
                                result.add(
                                        row.getInt(0) + "|" + row.getInt(1) + "|" + row.getInt(2)));
            }
            assertThat(result).containsExactly("1|10|200");
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testBatchFilter(boolean statsDenseStore) throws Exception {
        Consumer<Options> optionsSetter =
                options -> {
                    if (statsDenseStore) {
                        // pk table doesn't need value stats
                        options.set(CoreOptions.METADATA_STATS_MODE, "none");
                    }
                };
        writeData(optionsSetter);
        FileStoreTable table = createFileStoreTable(optionsSetter);

        PredicateBuilder builder = new PredicateBuilder(table.schema().logicalRowType());

        Predicate predicate = and(builder.equal(2, 201L), builder.equal(1, 21));
        List<Split> splits =
                toSplits(table.newSnapshotReader().withFilter(predicate).read().dataSplits());
        TableRead read = table.newRead();
        assertThat(getResult(read, splits, binaryRow(1), 0, BATCH_ROW_TO_STRING)).isEmpty();
        assertThat(getResult(read, splits, binaryRow(2), 0, BATCH_ROW_TO_STRING))
                .isEqualTo(
                        Arrays.asList(
                                // only filter on key should be performed,
                                // and records from the same file should also be selected
                                "2|21|20001|binary|varbinary|mapKey:mapVal|multiset",
                                "2|22|202|binary|varbinary|mapKey:mapVal|multiset"));
    }

    @Test
    public void testStreamingReadWrite() throws Exception {
        writeData();
        FileStoreTable table = createFileStoreTable();

        List<Split> splits =
                toSplits(table.newSnapshotReader().withMode(ScanMode.DELTA).read().dataSplits());
        TableRead read = table.newRead();
        assertThat(getResult(read, splits, binaryRow(1), 0, STREAMING_ROW_TO_STRING))
                .isEqualTo(
                        Collections.singletonList(
                                "-1|11|1001|binary|varbinary|mapKey:mapVal|multiset"));
        assertThat(getResult(read, splits, binaryRow(2), 0, STREAMING_ROW_TO_STRING))
                .isEqualTo(
                        Arrays.asList(
                                "-2|20|200|binary|varbinary|mapKey:mapVal|multiset",
                                "+2|21|20001|binary|varbinary|mapKey:mapVal|multiset",
                                "+2|22|202|binary|varbinary|mapKey:mapVal|multiset"));
    }

    @Test
    public void testBranchStreamingReadWrite() throws Exception {
        FileStoreTable table = createFileStoreTable();
        generateBranch(table);

        FileStoreTable tableBranch = createBranchTable(BRANCH_NAME);
        writeBranchData(tableBranch);

        List<Split> splits =
                toSplits(
                        tableBranch
                                .newSnapshotReader()
                                .withMode(ScanMode.DELTA)
                                .read()
                                .dataSplits());
        TableRead read = tableBranch.newRead();
        assertThat(getResult(read, splits, binaryRow(1), 0, STREAMING_ROW_TO_STRING))
                .isEqualTo(
                        Collections.singletonList(
                                "-1|11|1001|binary|varbinary|mapKey:mapVal|multiset"));
        assertThat(getResult(read, splits, binaryRow(2), 0, STREAMING_ROW_TO_STRING))
                .isEqualTo(
                        Arrays.asList(
                                "-2|20|200|binary|varbinary|mapKey:mapVal|multiset",
                                "+2|21|20001|binary|varbinary|mapKey:mapVal|multiset",
                                "+2|22|202|binary|varbinary|mapKey:mapVal|multiset"));
    }

    @Test
    public void testExpireSnapshotsKeepsBranchTag() throws Exception {
        FileStoreTable table = createFileStoreTable();
        try (StreamTableWrite write = table.newWrite(commitUser);
                StreamTableCommit commit = table.newCommit(commitUser)) {
            write.write(rowData(1, 10, 100L));
            commit.commit(0, write.prepareCommit(true, 0));
        }

        table.createBranch(BRANCH_NAME);
        FileStoreTable branchTable = table.switchToBranch(BRANCH_NAME);
        try (StreamTableWrite write = branchTable.newWrite(commitUser);
                StreamTableCommit commit = branchTable.newCommit(commitUser)) {
            write.write(rowData(1, 20, 200L));
            commit.commit(0, write.prepareCommit(true, 0));
        }
        long taggedSnapshotId = branchTable.snapshotManager().latestSnapshotId();
        branchTable.createTag("branch_tag", taggedSnapshotId);
        try (StreamTableWrite write = branchTable.newWrite(commitUser);
                StreamTableCommit commit = branchTable.newCommit(commitUser)) {
            write.write(rowData(1, 30, 300L));
            commit.commit(1, write.prepareCommit(true, 1));
            write.write(rowData(1, 40, 400L));
            commit.commit(2, write.prepareCommit(true, 2));
        }

        // the store tag manager must resolve tags in the branch tag directory
        assertThat(branchTable.store().newTagManager().tagDirectory())
                .isEqualTo(branchTable.tagManager().tagDirectory());

        Options options = new Options();
        options.set(CoreOptions.SNAPSHOT_NUM_RETAINED_MIN, 1);
        options.set(CoreOptions.SNAPSHOT_NUM_RETAINED_MAX, 1);
        options.set(SNAPSHOT_EXPIRE_LIMIT, Integer.MAX_VALUE);
        branchTable.copy(options.toMap()).newCommit("").expireSnapshots();
        assertThat(branchTable.snapshotManager().earliestSnapshotId())
                .isGreaterThan(taggedSnapshotId);

        // files of the tagged snapshot must survive expiration on the branch
        FileStoreTable tagTable =
                branchTable.copy(
                        Collections.singletonMap(CoreOptions.SCAN_TAG_NAME.key(), "branch_tag"));
        ReadBuilder readBuilder = tagTable.newReadBuilder();
        assertThat(
                        getResult(
                                readBuilder.newRead(),
                                readBuilder.newScan().plan().splits(),
                                BATCH_ROW_TO_STRING))
                .containsExactlyInAnyOrder("1|20|200|binary|varbinary|mapKey:mapVal|multiset");
    }

    @Test
    public void testStreamingProjection() throws Exception {
        writeData();
        FileStoreTable table = createFileStoreTable();

        List<Split> splits =
                toSplits(table.newSnapshotReader().withMode(ScanMode.DELTA).read().dataSplits());
        TableRead read = table.newRead().withProjection(PROJECTION);

        assertThat(getResult(read, splits, binaryRow(1), 0, STREAMING_PROJECTED_ROW_TO_STRING))
                .isEqualTo(Collections.singletonList("-1001|11"));
        assertThat(getResult(read, splits, binaryRow(2), 0, STREAMING_PROJECTED_ROW_TO_STRING))
                .isEqualTo(Arrays.asList("-200|20", "+20001|21", "+202|22"));
    }

    @Test
    public void testStreamingFilter() throws Exception {
        writeData();
        FileStoreTable table = createFileStoreTable();
        PredicateBuilder builder = new PredicateBuilder(table.schema().logicalRowType());

        Predicate predicate = and(builder.equal(2, 201L), builder.equal(1, 21));
        List<Split> splits =
                toSplits(
                        table.newSnapshotReader()
                                .withMode(ScanMode.DELTA)
                                .withFilter(predicate)
                                .read()
                                .dataSplits());
        TableRead read = table.newRead();
        assertThat(getResult(read, splits, binaryRow(1), 0, STREAMING_ROW_TO_STRING)).isEmpty();
        assertThat(getResult(read, splits, binaryRow(2), 0, STREAMING_ROW_TO_STRING))
                .isEqualTo(
                        Arrays.asList(
                                // only filter on key should be performed,
                                // and records from the same file should also be selected
                                "-2|20|200|binary|varbinary|mapKey:mapVal|multiset",
                                "+2|21|20001|binary|varbinary|mapKey:mapVal|multiset",
                                "+2|22|202|binary|varbinary|mapKey:mapVal|multiset"));
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testStreamingInputChangelog(boolean specificConfig) throws Exception {
        FileStoreTable table =
                createFileStoreTable(
                        conf -> {
                            conf.set(CHANGELOG_PRODUCER, ChangelogProducer.INPUT);
                            if (specificConfig) {
                                conf.set(FILE_FORMAT, "parquet");
                                conf.set(METADATA_STATS_MODE, "full");
                                conf.set(CHANGELOG_FILE_FORMAT, "avro");
                                conf.set(CHANGELOG_FILE_STATS_MODE, "none");
                            }
                        });
        StreamTableWrite write = table.newWrite(commitUser);
        StreamTableCommit commit = table.newCommit(commitUser);
        write.write(rowData(1, 10, 100L));
        write.write(rowData(1, 20, 200L));
        write.write(rowDataWithKind(RowKind.DELETE, 1, 10, 100L));
        write.write(rowData(1, 10, 101L));
        write.write(rowDataWithKind(RowKind.UPDATE_BEFORE, 1, 20, 200L));
        write.write(rowDataWithKind(RowKind.UPDATE_AFTER, 1, 20, 201L));
        write.write(rowDataWithKind(RowKind.UPDATE_BEFORE, 1, 10, 101L));
        write.write(rowDataWithKind(RowKind.UPDATE_AFTER, 1, 10, 102L));
        commit.commit(0, write.prepareCommit(true, 0));
        write.close();
        commit.close();

        List<Split> splits =
                toSplits(
                        table.newSnapshotReader().withMode(ScanMode.CHANGELOG).read().dataSplits());
        TableRead read = table.newRead();
        assertThat(getResult(read, splits, binaryRow(1), 0, CHANGELOG_ROW_TO_STRING))
                .containsExactlyInAnyOrder(
                        "+I 1|10|100|binary|varbinary|mapKey:mapVal|multiset",
                        "+I 1|20|200|binary|varbinary|mapKey:mapVal|multiset",
                        "-D 1|10|100|binary|varbinary|mapKey:mapVal|multiset",
                        "+I 1|10|101|binary|varbinary|mapKey:mapVal|multiset",
                        "-U 1|20|200|binary|varbinary|mapKey:mapVal|multiset",
                        "+U 1|20|201|binary|varbinary|mapKey:mapVal|multiset",
                        "-U 1|10|101|binary|varbinary|mapKey:mapVal|multiset",
                        "+U 1|10|102|binary|varbinary|mapKey:mapVal|multiset");

        if (specificConfig) {
            Snapshot snapshot = table.latestSnapshot().get();
            ManifestFileMeta manifest =
                    table.manifestListReader().read(snapshot.changelogManifestList()).get(0);
            DataFileMeta file = table.manifestFileReader().read(manifest.fileName()).get(0).file();
            assertThat(file.fileName()).endsWith(".avro");
            assertThat(file.valueStats().minValues().getFieldCount()).isEqualTo(0);
        }
    }

    @Test
    public void testStreamingFullChangelog() throws Exception {
        innerTestStreamingFullChangelog(options -> {});
    }

    @Test
    public void testStreamingFullChangelogWithSpill() throws Exception {
        innerTestStreamingFullChangelog(
                options -> options.set(CoreOptions.SORT_SPILL_THRESHOLD, 2));
    }

    private void innerTestStreamingFullChangelog(Consumer<Options> configure) throws Exception {
        FileStoreTable table =
                createFileStoreTable(
                        conf -> {
                            conf.set(CHANGELOG_PRODUCER, ChangelogProducer.FULL_COMPACTION);
                            configure.accept(conf);
                        });
        StreamTableWrite write =
                table.newWrite(commitUser).withIOManager(new IOManagerImpl(tempDir.toString()));
        StreamTableCommit commit = table.newCommit(commitUser);

        write.write(rowData(1, 10, 110L));
        write.write(rowData(1, 20, 120L));
        write.write(rowData(2, 10, 210L));
        write.write(rowData(2, 20, 220L));
        write.write(rowDataWithKind(RowKind.DELETE, 2, 10, 210L));
        write.compact(binaryRow(1), 0, true);
        write.compact(binaryRow(2), 0, true);
        commit.commit(0, write.prepareCommit(true, 0));

        List<Split> splits =
                toSplits(
                        table.newSnapshotReader().withMode(ScanMode.CHANGELOG).read().dataSplits());
        TableRead read = table.newRead();
        assertThat(getResult(read, splits, binaryRow(1), 0, CHANGELOG_ROW_TO_STRING))
                .containsExactlyInAnyOrder(
                        "+I 1|10|110|binary|varbinary|mapKey:mapVal|multiset",
                        "+I 1|20|120|binary|varbinary|mapKey:mapVal|multiset");
        assertThat(getResult(read, splits, binaryRow(2), 0, CHANGELOG_ROW_TO_STRING))
                .containsExactlyInAnyOrder("+I 2|20|220|binary|varbinary|mapKey:mapVal|multiset");

        write.write(rowData(1, 30, 130L));
        write.write(rowData(1, 40, 140L));
        write.write(rowData(2, 30, 230L));
        write.write(rowData(2, 40, 240L));
        commit.commit(1, write.prepareCommit(true, 1));

        write.write(rowDataWithKind(RowKind.DELETE, 1, 40, 140L));
        write.write(rowData(2, 40, 241L));
        write.compact(binaryRow(1), 0, true);
        write.compact(binaryRow(2), 0, true);
        commit.commit(2, write.prepareCommit(true, 2));

        splits =
                toSplits(
                        table.newSnapshotReader().withMode(ScanMode.CHANGELOG).read().dataSplits());
        assertThat(getResult(read, splits, binaryRow(1), 0, CHANGELOG_ROW_TO_STRING))
                .containsExactlyInAnyOrder("+I 1|30|130|binary|varbinary|mapKey:mapVal|multiset");
        assertThat(getResult(read, splits, binaryRow(2), 0, CHANGELOG_ROW_TO_STRING))
                .containsExactlyInAnyOrder(
                        "+I 2|30|230|binary|varbinary|mapKey:mapVal|multiset",
                        "+I 2|40|241|binary|varbinary|mapKey:mapVal|multiset");

        write.write(rowData(1, 20, 121L));
        write.write(rowData(1, 30, 131L));
        write.write(rowData(2, 30, 231L));
        commit.commit(3, write.prepareCommit(true, 3));

        write.write(rowDataWithKind(RowKind.DELETE, 1, 20, 121L));
        write.write(rowData(1, 30, 132L));
        write.write(rowData(1, 40, 141L));
        write.write(rowDataWithKind(RowKind.DELETE, 2, 20, 220L));
        write.write(rowData(2, 20, 221L));
        write.write(rowDataWithKind(RowKind.DELETE, 2, 20, 221L));
        write.write(rowData(2, 40, 242L));
        write.compact(binaryRow(1), 0, true);
        write.compact(binaryRow(2), 0, true);
        commit.commit(4, write.prepareCommit(true, 4));

        write.close();
        commit.close();

        splits =
                toSplits(
                        table.newSnapshotReader().withMode(ScanMode.CHANGELOG).read().dataSplits());
        assertThat(getResult(read, splits, binaryRow(1), 0, CHANGELOG_ROW_TO_STRING))
                .containsExactlyInAnyOrder(
                        "-D 1|20|120|binary|varbinary|mapKey:mapVal|multiset",
                        "-U 1|30|130|binary|varbinary|mapKey:mapVal|multiset",
                        "+U 1|30|132|binary|varbinary|mapKey:mapVal|multiset",
                        "+I 1|40|141|binary|varbinary|mapKey:mapVal|multiset");
        assertThat(getResult(read, splits, binaryRow(2), 0, CHANGELOG_ROW_TO_STRING))
                .containsExactlyInAnyOrder(
                        "-D 2|20|220|binary|varbinary|mapKey:mapVal|multiset",
                        "-U 2|30|230|binary|varbinary|mapKey:mapVal|multiset",
                        "+U 2|30|231|binary|varbinary|mapKey:mapVal|multiset",
                        "-U 2|40|241|binary|varbinary|mapKey:mapVal|multiset",
                        "+U 2|40|242|binary|varbinary|mapKey:mapVal|multiset");
    }

    private void writeData() throws Exception {
        writeData(options -> {});
    }

    private void writeData(Consumer<Options> optionsSetter) throws Exception {
        FileStoreTable table = createFileStoreTable(optionsSetter);
        StreamTableWrite write = table.newWrite(commitUser);
        StreamTableCommit commit = table.newCommit(commitUser);

        write.write(rowData(1, 10, 100L));
        write.write(rowData(2, 20, 200L));
        write.write(rowData(1, 11, 101L));
        commit.commit(0, write.prepareCommit(true, 0));

        write.write(rowData(1, 10, 1000L));
        write.write(rowData(2, 21, 201L));
        write.write(rowData(2, 21, 2001L));
        commit.commit(1, write.prepareCommit(true, 1));

        write.write(rowData(1, 11, 1001L));
        write.write(rowData(2, 21, 20001L));
        write.write(rowData(2, 22, 202L));
        write.write(rowDataWithKind(RowKind.DELETE, 1, 11, 1001L));
        write.write(rowDataWithKind(RowKind.DELETE, 2, 20, 200L));
        commit.commit(2, write.prepareCommit(true, 2));

        write.close();
        commit.close();
    }

    private void writeBranchData(FileStoreTable table) throws Exception {
        StreamTableWrite write = table.newWrite(commitUser);
        StreamTableCommit commit = table.newCommit(commitUser);

        write.write(rowData(1, 10, 100L));
        write.write(rowData(2, 20, 200L));
        write.write(rowData(1, 11, 101L));
        commit.commit(0, write.prepareCommit(true, 0));

        write.write(rowData(1, 10, 1000L));
        write.write(rowData(2, 21, 201L));
        write.write(rowData(2, 21, 2001L));
        commit.commit(1, write.prepareCommit(true, 1));

        write.write(rowData(1, 11, 1001L));
        write.write(rowData(2, 21, 20001L));
        write.write(rowData(2, 22, 202L));
        write.write(rowDataWithKind(RowKind.DELETE, 1, 11, 1001L));
        write.write(rowDataWithKind(RowKind.DELETE, 2, 20, 200L));
        commit.commit(2, write.prepareCommit(true, 2));

        write.close();
        commit.close();
    }

    @Override
    @Test
    public void testReadFilter() throws Exception {
        FileStoreTable table = createFileStoreTable();

        StreamTableWrite write = table.newWrite(commitUser);
        StreamTableCommit commit = table.newCommit(commitUser);

        write.write(rowData(1, 10, 100L));
        write.write(rowData(1, 20, 200L));
        commit.commit(0, write.prepareCommit(true, 0));

        write.write(rowData(1, 30, 300L));
        write.write(rowData(1, 40, 400L));
        commit.commit(1, write.prepareCommit(true, 1));

        write.write(rowData(1, 50, 500L));
        write.write(rowData(1, 60, 600L));
        commit.commit(2, write.prepareCommit(true, 2));

        PredicateBuilder builder = new PredicateBuilder(ROW_TYPE);
        List<Split> splits = toSplits(table.newSnapshotReader().read().dataSplits());

        // push down key filter a = 30
        TableRead read = table.newRead().withFilter(builder.equal(1, 30));
        assertThat(getResult(read, splits, binaryRow(1), 0, BATCH_ROW_TO_STRING))
                .hasSameElementsAs(
                        Arrays.asList(
                                "1|30|300|binary|varbinary|mapKey:mapVal|multiset",
                                "1|40|400|binary|varbinary|mapKey:mapVal|multiset"));

        // push down value filter b = 300L
        read = table.newRead().withFilter(builder.equal(2, 300L));
        assertThat(getResult(read, splits, binaryRow(1), 0, BATCH_ROW_TO_STRING))
                .hasSameElementsAs(
                        Arrays.asList(
                                "1|30|300|binary|varbinary|mapKey:mapVal|multiset",
                                "1|40|400|binary|varbinary|mapKey:mapVal|multiset"));

        // push down both key filter and value filter
        read =
                table.newRead()
                        .withFilter(
                                PredicateBuilder.or(builder.equal(1, 10), builder.equal(2, 300L)));
        assertThat(getResult(read, splits, binaryRow(1), 0, BATCH_ROW_TO_STRING))
                .hasSameElementsAs(
                        Arrays.asList(
                                "1|10|100|binary|varbinary|mapKey:mapVal|multiset",
                                "1|20|200|binary|varbinary|mapKey:mapVal|multiset",
                                "1|30|300|binary|varbinary|mapKey:mapVal|multiset",
                                "1|40|400|binary|varbinary|mapKey:mapVal|multiset"));

        // update pk 60, 10
        write.write(rowData(1, 60, 500L));
        write.write(rowData(1, 10, 10L));
        commit.commit(3, write.prepareCommit(true, 3));

        write.close();
        commit.close();

        // cannot push down value filter b = 600L
        splits = toSplits(table.newSnapshotReader().read().dataSplits());
        read = table.newRead().withFilter(builder.equal(2, 600L));
        assertThat(getResult(read, splits, binaryRow(1), 0, BATCH_ROW_TO_STRING))
                .hasSameElementsAs(
                        Arrays.asList(
                                "1|10|10|binary|varbinary|mapKey:mapVal|multiset",
                                "1|20|200|binary|varbinary|mapKey:mapVal|multiset",
                                "1|30|300|binary|varbinary|mapKey:mapVal|multiset",
                                "1|40|400|binary|varbinary|mapKey:mapVal|multiset",
                                "1|50|500|binary|varbinary|mapKey:mapVal|multiset",
                                "1|60|500|binary|varbinary|mapKey:mapVal|multiset"));
    }

    @Test
    public void testPartialUpdateIgnoreDelete() throws Exception {
        FileStoreTable table =
                createFileStoreTable(
                        conf -> {
                            conf.set(
                                    CoreOptions.MERGE_ENGINE,
                                    CoreOptions.MergeEngine.PARTIAL_UPDATE);
                            conf.set(CoreOptions.IGNORE_DELETE, true);
                        });
        StreamTableWrite write = table.newWrite(commitUser);
        StreamTableCommit commit = table.newCommit(commitUser);
        write.write(rowData(1, 10, 200L));
        write.write(rowDataWithKind(RowKind.DELETE, 1, 10, 100L));
        write.write(rowDataWithKind(RowKind.UPDATE_BEFORE, 1, 10, 100L));
        write.write(rowDataWithKind(RowKind.DELETE, 1, 20, 400L));
        commit.commit(0, write.prepareCommit(true, 0));
        write.close();
        commit.close();

        List<Split> splits = toSplits(table.newSnapshotReader().read().dataSplits());
        TableRead read = table.newRead();
        assertThat(getResult(read, splits, binaryRow(1), 0, BATCH_ROW_TO_STRING))
                .isEqualTo(
                        Collections.singletonList(
                                "1|10|200|binary|varbinary|mapKey:mapVal|multiset"));
    }

    @Test
    public void testWithShard() throws Exception {
        FileStoreTable table = createFileStoreTable(conf -> conf.set(BUCKET, 5));
        innerTestWithShard(table);
    }

    @Test
    public void testWithShardDeletionVectors() throws Exception {
        FileStoreTable table =
                createFileStoreTable(
                        conf -> {
                            conf.set(BUCKET, 5);
                            conf.set(DELETION_VECTORS_ENABLED, true);
                        });
        innerTestWithShard(table);
    }

    @Test
    public void testDeletionVectorsWithFileIndexInFile() throws Exception {
        FileStoreTable table =
                createFileStoreTable(
                        conf -> {
                            conf.set(BUCKET, 1);
                            conf.set(DELETION_VECTORS_ENABLED, true);
                            conf.set(TARGET_FILE_SIZE, MemorySize.ofBytes(1));
                            conf.set("file-index.bloom-filter.columns", "b");
                            conf.set(FILE_FORMAT_PER_LEVEL, singletonMap("0", "avro"));
                        });

        StreamTableWrite write =
                table.newWrite(commitUser).withIOManager(new IOManagerImpl(tempDir.toString()));
        StreamTableCommit commit = table.newCommit(commitUser);

        write.write(rowData(1, 1, 300L));
        write.write(rowData(1, 2, 400L));
        write.write(rowData(1, 3, 200L));
        write.write(rowData(1, 4, 500L));
        commit.commit(0, write.prepareCommit(true, 0));

        // assert forcing rewriting when upgrading from level 0 to level x with different file
        // formats
        List<Split> splits = table.newReadBuilder().newScan().plan().splits();
        assertThat(((DataSplit) splits.get(0)).dataFiles().get(0).fileName()).endsWith("parquet");

        write.write(rowData(1, 5, 100L));
        write.write(rowData(1, 6, 600L));
        write.write(rowData(1, 7, 400L));
        commit.commit(1, write.prepareCommit(true, 1));

        PredicateBuilder builder = new PredicateBuilder(ROW_TYPE);
        splits = toSplits(table.newSnapshotReader().read().dataSplits());
        assertThat(((DataSplit) splits.get(0)).dataFiles().size()).isEqualTo(2);
        TableRead read = table.newRead().withFilter(builder.equal(2, 300L));
        assertThat(getResult(read, splits, BATCH_ROW_TO_STRING))
                .hasSameElementsAs(
                        Arrays.asList(
                                "1|1|300|binary|varbinary|mapKey:mapVal|multiset",
                                "1|2|400|binary|varbinary|mapKey:mapVal|multiset",
                                "1|3|200|binary|varbinary|mapKey:mapVal|multiset",
                                "1|4|500|binary|varbinary|mapKey:mapVal|multiset"));
    }

    @Test
    public void testDeletionVectorsSkipFullyDeletedFile() throws Exception {
        FileStoreTable table =
                createFileStoreTable(
                        conf -> {
                            conf.set(BUCKET, 1);
                            conf.set(DELETION_VECTORS_ENABLED, true);
                            // roll a new file every 1000 rows
                            conf.set(TARGET_FILE_SIZE, MemorySize.ofBytes(1));
                        });

        StreamTableWrite write =
                table.newWrite(commitUser).withIOManager(new IOManagerImpl(tempDir.toString()));
        StreamTableCommit commit = table.newCommit(commitUser);
        for (int i = 0; i < 3000; i++) {
            write.write(rowData(1, i, i * 100L));
        }
        commit.commit(0, write.prepareCommit(true, 0));
        // updating keys 0 to 999 deletes every row of the first file
        for (int i = 0; i < 1000; i++) {
            write.write(rowData(1, i, i * 100L + 1));
        }
        commit.commit(1, write.prepareCommit(true, 1));
        write.close();
        commit.close();

        List<DataSplit> dataSplits = table.newSnapshotReader().read().dataSplits();
        assertThat(dataSplits).hasSize(1);
        DataSplit split = dataSplits.get(0);
        DataFileMeta fullyDeleted = null;
        for (int i = 0; i < split.dataFiles().size(); i++) {
            DataFileMeta file = split.dataFiles().get(i);
            DeletionFile deletionFile = split.deletionFiles().get().get(i);
            if (deletionFile != null
                    && Objects.equals(deletionFile.cardinality(), file.rowCount())) {
                fullyDeleted = file;
            }
        }
        assertThat(fullyDeleted).isNotNull();

        // the fully deleted file is not opened, so reading does not need it
        table.fileIO()
                .delete(
                        table.store()
                                .pathFactory()
                                .createDataFilePathFactory(split.partition(), split.bucket())
                                .toPath(fullyDeleted),
                        false);
        List<String> result = getResult(table.newRead(), toSplits(dataSplits), BATCH_ROW_TO_STRING);
        assertThat(result).hasSize(3000);
        assertThat(result)
                .contains(
                        "1|0|1|binary|varbinary|mapKey:mapVal|multiset",
                        "1|999|99901|binary|varbinary|mapKey:mapVal|multiset",
                        "1|1000|100000|binary|varbinary|mapKey:mapVal|multiset");
    }

    @Test
    public void testDeletionVectorsWithParquetFilter() throws Exception {
        // RowGroup record range [pk] :
        //
        // RowGroup-0 :  [0-93421)
        // RowGroup-1 :  [93421-187794)
        // RowGroup-2 :  [187794-200000)
        //
        // ColumnPage record count :
        //
        // col-0 : 300
        // col-1 : 200
        // col-2 : 300
        // col-3 : 300
        // col-4 : 300
        // col-5 : 200
        // col-6 : 100
        // col-7 : 100
        // col-8 : 100
        // col-9 : 100
        // col-10 : 100
        // col-11 : 300

        FileStoreTable table =
                createFileStoreTable(
                        conf -> {
                            conf.set(BUCKET, 1);
                            conf.set(DELETION_VECTORS_ENABLED, true);
                            conf.set(FILE_FORMAT, "parquet");
                            conf.set("parquet.block.size", "1048576");
                            conf.set("parquet.page.size", "1024");
                        });

        BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();

        BatchTableWrite write =
                (BatchTableWrite)
                        writeBuilder
                                .newWrite()
                                .withIOManager(new IOManagerImpl(tempDir.toString()));

        for (int i = 0; i < 200000; i++) {
            write.write(rowData(1, i, i * 100L));
        }

        List<CommitMessage> messages = write.prepareCommit();
        BatchTableCommit commit = writeBuilder.newCommit();
        commit.commit(messages);
        write =
                (BatchTableWrite)
                        writeBuilder
                                .newWrite()
                                .withIOManager(new IOManagerImpl(tempDir.toString()));
        for (int i = 110000; i < 115000; i++) {
            write.write(rowDataWithKind(RowKind.DELETE, 1, i, i * 100L));
        }

        for (int i = 130000; i < 135000; i++) {
            write.write(rowDataWithKind(RowKind.DELETE, 1, i, i * 100L));
        }

        messages = write.prepareCommit();
        commit = writeBuilder.newCommit();
        commit.commit(messages);

        PredicateBuilder builder = new PredicateBuilder(ROW_TYPE);
        List<Split> splits = toSplits(table.newSnapshotReader().read().dataSplits());
        Random random = new Random();

        // point filter

        for (int i = 0; i < 10; i++) {
            int value = random.nextInt(110000);
            TableRead read = table.newRead().withFilter(builder.equal(1, value)).executeFilter();
            assertThat(getResult(read, splits, BATCH_ROW_TO_STRING))
                    .isEqualTo(
                            Arrays.asList(
                                    String.format(
                                            "%d|%d|%d|binary|varbinary|mapKey:mapVal|multiset",
                                            1, value, value * 100L)));
        }

        for (int i = 0; i < 10; i++) {
            int value = 130000 + random.nextInt(5000);
            TableRead read = table.newRead().withFilter(builder.equal(1, value)).executeFilter();
            assertThat(getResult(read, splits, BATCH_ROW_TO_STRING)).isEmpty();
        }

        TableRead tableRead =
                table.newRead()
                        .withFilter(
                                PredicateBuilder.and(
                                        builder.greaterOrEqual(1, 100000),
                                        builder.lessThan(1, 150000)))
                        .executeFilter();

        List<String> result = getResult(tableRead, splits, BATCH_ROW_TO_STRING);

        assertThat(result.size()).isEqualTo(40000); // filter 10000

        assertThat(result)
                .doesNotContain("1|110000|11000000|binary|varbinary|mapKey:mapVal|multiset");
        assertThat(result)
                .doesNotContain("1|114999|11499900|binary|varbinary|mapKey:mapVal|multiset");
        assertThat(result)
                .doesNotContain("1|130000|13000000|binary|varbinary|mapKey:mapVal|multiset");
        assertThat(result)
                .doesNotContain("1|134999|13499900|binary|varbinary|mapKey:mapVal|multiset");
        assertThat(result).contains("1|100000|10000000|binary|varbinary|mapKey:mapVal|multiset");
        assertThat(result).contains("1|149999|14999900|binary|varbinary|mapKey:mapVal|multiset");

        assertThat(result).contains("1|101099|10109900|binary|varbinary|mapKey:mapVal|multiset");
        assertThat(result).contains("1|115000|11500000|binary|varbinary|mapKey:mapVal|multiset");
        assertThat(result).contains("1|129999|12999900|binary|varbinary|mapKey:mapVal|multiset");
        assertThat(result).contains("1|135000|13500000|binary|varbinary|mapKey:mapVal|multiset");
    }

    @Test
    public void testDeletionVectorsWithFileIndexInMeta() throws Exception {
        FileStoreTable table =
                createFileStoreTable(
                        conf -> {
                            conf.set(BUCKET, 1);
                            conf.set(DELETION_VECTORS_ENABLED, true);
                            conf.set(TARGET_FILE_SIZE, MemorySize.ofBytes(1));
                            conf.set("file-index.bloom-filter.columns", "b");
                            conf.set("file-index.bloom-filter.b.items", "20");
                        });

        StreamTableWrite write =
                table.newWrite(commitUser).withIOManager(new IOManagerImpl(tempDir.toString()));
        StreamTableCommit commit = table.newCommit(commitUser);

        write.write(rowData(1, 1, 300L));
        write.write(rowData(1, 2, 400L));
        write.write(rowData(1, 3, 200L));
        write.write(rowData(1, 4, 500L));
        commit.commit(0, write.prepareCommit(true, 0));

        write.write(rowData(1, 5, 100L));
        write.write(rowData(1, 6, 600L));
        write.write(rowData(1, 7, 400L));
        commit.commit(1, write.prepareCommit(true, 1));

        PredicateBuilder builder = new PredicateBuilder(ROW_TYPE);
        Predicate predicate = builder.equal(2, 300L);

        List<Split> splits =
                toSplits(table.newSnapshotReader().withFilter(predicate).read().dataSplits());

        assertThat(((DataSplit) splits.get(0)).dataFiles().size()).isEqualTo(1);
    }

    @Test
    public void testDeletionVectorsCompactionSkipsFullyDeletedFile() throws Exception {
        FileStoreTable table =
                createFileStoreTable(
                        conf -> {
                            conf.set(BUCKET, 1);
                            conf.set(DELETION_VECTORS_ENABLED, true);
                            // roll a new file every 1000 rows
                            conf.set(TARGET_FILE_SIZE, MemorySize.ofBytes(1));
                        });

        StreamTableWrite write =
                table.newWrite(commitUser).withIOManager(new IOManagerImpl(tempDir.toString()));
        StreamTableCommit commit = table.newCommit(commitUser);
        for (int i = 0; i < 3000; i++) {
            write.write(rowData(1, i, i * 100L));
        }
        commit.commit(0, write.prepareCommit(true, 0));
        // updating keys 0 to 999 deletes every row of the first file
        for (int i = 0; i < 1000; i++) {
            write.write(rowData(1, i, i * 100L + 1));
        }
        commit.commit(1, write.prepareCommit(true, 1));

        List<DataSplit> dataSplits = table.newSnapshotReader().read().dataSplits();
        assertThat(dataSplits).hasSize(1);
        DataSplit split = dataSplits.get(0);
        DataFileMeta fullyDeleted = null;
        for (int i = 0; i < split.dataFiles().size(); i++) {
            DataFileMeta file = split.dataFiles().get(i);
            if (split.deletionFiles().get().get(i) != null
                    && Objects.equals(
                            split.deletionFiles().get().get(i).cardinality(), file.rowCount())) {
                fullyDeleted = file;
            }
        }
        assertThat(fullyDeleted).isNotNull();

        // the fully deleted file is not opened, so compaction does not need it
        table.fileIO()
                .delete(
                        table.store()
                                .pathFactory()
                                .createDataFilePathFactory(split.partition(), split.bucket())
                                .toPath(fullyDeleted),
                        false);
        write.compact(split.partition(), split.bucket(), true);
        commit.commit(2, write.prepareCommit(true, 2));
        write.close();
        commit.close();

        List<String> result =
                getResult(
                        table.newRead(),
                        toSplits(table.newSnapshotReader().read().dataSplits()),
                        BATCH_ROW_TO_STRING);
        assertThat(result).hasSize(3000);
        assertThat(result)
                .contains(
                        "1|0|1|binary|varbinary|mapKey:mapVal|multiset",
                        "1|999|99901|binary|varbinary|mapKey:mapVal|multiset",
                        "1|1000|100000|binary|varbinary|mapKey:mapVal|multiset");
    }

    @Test
    public void testDeletionVectorsCombineWithFileIndexPushDownParquet() throws Exception {
        FileStoreTable table =
                createFileStoreTable(
                        conf -> {
                            conf.set(BUCKET, 1);
                            conf.set(FILE_FORMAT, FILE_FORMAT_PARQUET);
                            conf.set(DELETION_VECTORS_ENABLED, true);
                            conf.set("parquet.block.size", "524288");
                            conf.set("parquet.page.size.row.check.min", "100");
                            conf.set("parquet.page.row.count.limit", "300");
                            conf.set("file-index.bitmap.columns", "b");
                        });

        BatchWriteBuilder batchWriteBuilder = table.newBatchWriteBuilder();
        BatchTableWrite batchWrite;
        BatchTableCommit batchCommit;

        // test bitmap index and deletion vector merge and using EmptyFileRecordReader to read
        batchWrite =
                (BatchTableWrite)
                        batchWriteBuilder
                                .newWrite()
                                .withIOManager(new IOManagerImpl(tempDir.toString()));
        batchCommit = batchWriteBuilder.newCommit();
        batchWrite.write(rowData(1, 1, 300L));
        batchWrite.write(rowData(1, 2, 400L));
        batchWrite.write(rowData(1, 3, 100L));
        batchWrite.write(rowData(1, 4, 100L));
        batchCommit.commit(batchWrite.prepareCommit());
        batchWrite.close();
        batchCommit.close();

        batchWrite =
                (BatchTableWrite)
                        batchWriteBuilder
                                .newWrite()
                                .withIOManager(new IOManagerImpl(tempDir.toString()));
        batchCommit = batchWriteBuilder.newCommit();
        batchWrite.write(rowDataWithKind(RowKind.DELETE, 1, 1, 300L));
        batchCommit.commit(batchWrite.prepareCommit());
        batchWrite.close();
        batchCommit.close();

        Predicate predicate = new PredicateBuilder(table.rowType()).equal(2, 300L);
        TableScan.Plan plan = table.newScan().plan();
        RecordReader<InternalRow> reader =
                table.newRead().withFilter(predicate).createReader(plan.splits());
        AtomicInteger cnt = new AtomicInteger(0);
        reader.forEachRemaining(row -> cnt.incrementAndGet());
        assertThat(cnt.get()).isEqualTo(0);
        reader.close();

        // truncate table
        BatchTableCommit truncateCommit = table.newBatchWriteBuilder().newCommit();
        truncateCommit.truncateTable();
        truncateCommit.close();

        // test parquet row ranges filtering
        int bound = 100;
        Random random = new Random();
        Map<Integer, Long> expectedMap = new HashMap<>();
        batchWrite =
                (BatchTableWrite)
                        batchWriteBuilder
                                .newWrite()
                                .withIOManager(new IOManagerImpl(tempDir.toString()));
        batchCommit = batchWriteBuilder.newCommit();
        for (int i = 0; i < 100000; i++) {
            long next = random.nextInt(bound);
            expectedMap.put(i, next);
            batchWrite.write(rowData(1, i, next));
        }
        batchCommit.commit(batchWrite.prepareCommit());
        batchWrite.close();
        batchCommit.close();

        batchWrite =
                (BatchTableWrite)
                        batchWriteBuilder
                                .newWrite()
                                .withIOManager(new IOManagerImpl(tempDir.toString()));
        batchCommit = batchWriteBuilder.newCommit();
        for (int i = 25000; i < 50000; i++) {
            batchWrite.write(rowDataWithKind(RowKind.DELETE, 1, i, expectedMap.remove(i)));
        }
        batchCommit.commit(batchWrite.prepareCommit());
        batchWrite.close();
        batchCommit.close();

        for (int i = 0; i < bound; i++) {
            long next = i;
            predicate = new PredicateBuilder(table.rowType()).equal(2, next);
            plan = table.newScan().plan();
            reader = table.newRead().withFilter(predicate).createReader(plan.splits());
            AtomicLong expectedCnt = new AtomicLong(0);
            reader.forEachRemaining(
                    row -> {
                        expectedCnt.incrementAndGet();
                        assertThat(row.getLong(2)).isEqualTo(expectedMap.get(row.getInt(1)));
                    });
            long count =
                    expectedMap.entrySet().stream().filter(x -> x.getValue().equals(next)).count();
            assertThat(expectedCnt.get()).isEqualTo(count);
            reader.close();
        }
    }

    @Test
    public void testTopNPushDownInDeletionVectorMode() throws Exception {
        String indexColumnName = "b";
        FileStoreTable table =
                createFileStoreTable(
                        conf -> {
                            conf.set(BUCKET, 1);
                            conf.set(FILE_FORMAT, FILE_FORMAT_PARQUET);
                            conf.set(DELETION_VECTORS_ENABLED, true);
                            conf.set("parquet.block.size", "524288");
                            conf.set("parquet.page.size.row.check.min", "100");
                            conf.set("parquet.page.row.count.limit", "300");
                            conf.set("file-index.range-bitmap.columns", indexColumnName);
                        });

        int rowCount = 1000000;
        StreamTableWrite write =
                table.newWrite(commitUser).withIOManager(new IOManagerImpl(tempDir.toString()));
        StreamTableCommit commit = table.newCommit(commitUser);

        // append
        for (int i = 0; i < rowCount; i++) {
            write.write(rowDataWithKind(RowKind.INSERT, 1, i, (long) i));
        }
        commit.commit(0, write.prepareCommit(true, 0));

        // delete [0, 20000]
        int min = 20000;
        for (int i = 0; i < 20000; i++) {
            write.write(rowDataWithKind(RowKind.DELETE, 1, i, (long) i));
        }
        commit.commit(1, write.prepareCommit(true, 1));

        // delete (rowCount - 20000, rowCount)
        int max = rowCount - 20000;
        for (int i = rowCount - 20000; i < rowCount; i++) {
            write.write(rowDataWithKind(RowKind.DELETE, 1, i, (long) i));
        }
        commit.commit(2, write.prepareCommit(true, 2));
        write.close();
        commit.close();

        // test bottom k
        {
            int k = new Random().nextInt(100);
            RoaringBitmap32 bitmap = RoaringBitmap32.bitmapOfRange(min, min + k);
            DataField field = table.schema().nameToFieldMap().get(indexColumnName);
            FieldRef ref = new FieldRef(field.id(), field.name(), field.type());
            TopN topN = new TopN(ref, ASCENDING, NULLS_LAST, k);
            TableScan.Plan plan = table.newScan().plan();
            RecordReader<InternalRow> reader =
                    table.newRead().withTopN(topN).createReader(plan.splits());
            AtomicInteger cnt = new AtomicInteger(0);
            RoaringBitmap32 actual = new RoaringBitmap32();
            reader.forEachRemaining(
                    row -> {
                        cnt.incrementAndGet();
                        actual.add((int) row.getLong(2));
                    });
            assertThat(cnt.get()).isEqualTo(k);
            assertThat(actual).isEqualTo(bitmap);
            reader.close();
        }

        // test top k
        {
            int k = new Random().nextInt(100);
            RoaringBitmap32 bitmap = RoaringBitmap32.bitmapOfRange(max - k, max);
            DataField field = table.schema().nameToFieldMap().get(indexColumnName);
            FieldRef ref = new FieldRef(field.id(), field.name(), field.type());
            TopN topN = new TopN(ref, DESCENDING, NULLS_LAST, k);
            TableScan.Plan plan = table.newScan().plan();
            RecordReader<InternalRow> reader =
                    table.newRead().withTopN(topN).createReader(plan.splits());
            AtomicInteger cnt = new AtomicInteger(0);
            RoaringBitmap32 actual = new RoaringBitmap32();
            reader.forEachRemaining(
                    row -> {
                        cnt.incrementAndGet();
                        actual.add((int) row.getLong(2));
                    });
            assertThat(cnt.get()).isEqualTo(k);
            assertThat(actual).isEqualTo(bitmap);
            reader.close();
        }
    }

    @Test
    public void testLimitPushDownInDeletionVectorMode() throws Exception {
        FileStoreTable table =
                createFileStoreTable(
                        conf -> {
                            conf.set(BUCKET, 2);
                            conf.set(FILE_FORMAT, FILE_FORMAT_PARQUET);
                            conf.set(DELETION_VECTORS_ENABLED, true);
                            conf.set(SOURCE_SPLIT_TARGET_SIZE, MemorySize.ofBytes(1));
                            conf.set("parquet.block.size", "524288");
                            conf.set("parquet.page.size.row.check.min", "100");
                            conf.set("parquet.page.row.count.limit", "300");
                        });

        int rowCount = 10000;
        StreamTableWrite write =
                table.newWrite(commitUser).withIOManager(new IOManagerImpl(tempDir.toString()));
        StreamTableCommit commit = table.newCommit(commitUser);

        // append
        for (int i = 0; i < rowCount; i++) {
            write.write(rowDataWithKind(RowKind.INSERT, 1, i, (long) i));
        }
        commit.commit(0, write.prepareCommit(true, 0));

        // delete [0, 2000]
        for (int i = 0; i < 2000; i++) {
            write.write(rowDataWithKind(RowKind.DELETE, 1, i, (long) i));
        }
        commit.commit(1, write.prepareCommit(true, 1));

        // delete (rowCount - 2000, rowCount)
        for (int i = rowCount - 2000; i < rowCount; i++) {
            write.write(rowDataWithKind(RowKind.DELETE, 1, i, (long) i));
        }
        commit.commit(2, write.prepareCommit(true, 2));
        write.close();
        commit.close();

        // test limit push down
        {
            int limit = new RandomDataGenerator().nextInt(1, 1000);
            TableScan.Plan plan = table.newScan().withLimit(limit).plan();
            assertThat(plan.splits()).hasSize(1);

            RecordReader<InternalRow> reader =
                    table.newRead().withLimit(limit).createReader(plan.splits());
            AtomicInteger cnt = new AtomicInteger(0);
            reader.forEachRemaining(row -> cnt.incrementAndGet());
            assertThat(cnt.get()).isEqualTo(limit);
            reader.close();
        }
    }

    @Test
    public void testWithShardFirstRow() throws Exception {
        FileStoreTable table =
                createFileStoreTable(
                        conf -> {
                            conf.set(BUCKET, 5);
                            conf.set(MERGE_ENGINE, FIRST_ROW);
                        });
        innerTestWithShard(table);
    }

    @Test
    public void testSlowCommit() throws Exception {
        FileStoreTable table = createFileStoreTable();
        StreamTableWrite write = table.newWrite(commitUser);
        StreamTableCommit commit = table.newCommit(commitUser);

        write.write(rowData(1, 10, 100L));
        write.write(rowData(1, 20, 200L));
        List<CommitMessage> committables0 = write.prepareCommit(false, 0);

        write.write(rowData(2, 10, 300L));
        List<CommitMessage> committables1 = write.prepareCommit(false, 1);

        write.write(rowData(1, 20, 201L));
        List<CommitMessage> committables2 = write.prepareCommit(true, 2);

        commit.commit(0, committables0);
        commit.commit(1, committables1);
        commit.commit(2, committables2);

        write.close();
        commit.close();

        List<Split> splits = toSplits(table.newSnapshotReader().read().dataSplits());
        TableRead read = table.newRead();
        assertThat(getResult(read, splits, binaryRow(1), 0, BATCH_ROW_TO_STRING))
                .isEqualTo(
                        Arrays.asList(
                                "1|10|100|binary|varbinary|mapKey:mapVal|multiset",
                                "1|20|201|binary|varbinary|mapKey:mapVal|multiset"));
        assertThat(getResult(read, splits, binaryRow(2), 0, BATCH_ROW_TO_STRING))
                .isEqualTo(
                        Collections.singletonList(
                                "2|10|300|binary|varbinary|mapKey:mapVal|multiset"));
    }

    @Test
    public void testIncrementalSplitOverwrite() throws Exception {
        FileStoreTable table = createFileStoreTable();
        StreamTableWrite write = table.newWrite(commitUser);
        InnerTableCommit commit = table.newCommit(commitUser);

        write.write(rowData(1, 10, 100L));
        write.write(rowData(1, 20, 200L));
        commit.commit(0, write.prepareCommit(true, 0));

        SnapshotReader snapshotReader = table.newSnapshotReader().withMode(ScanMode.DELTA);
        List<DataSplit> splits0 = snapshotReader.read().dataSplits();
        assertThat(splits0).hasSize(1);
        assertThat(splits0.get(0).dataFiles()).hasSize(1);

        write.write(rowData(1, 10, 1000L));
        write.write(rowData(1, 20, 2000L));
        Map<String, String> overwritePartition = new HashMap<>();
        overwritePartition.put("pt", "1");
        commit.withOverwrite(overwritePartition);
        commit.commit(1, write.prepareCommit(true, 1));

        List<DataSplit> splits1 = snapshotReader.read().dataSplits();
        assertThat(splits1).hasSize(1);
        assertThat(splits1.get(0).dataFiles()).hasSize(1);
        assertThat(splits1.get(0).dataFiles().get(0).fileName())
                .isNotEqualTo(splits0.get(0).dataFiles().get(0).fileName());
        write.close();
        commit.close();
    }

    @Test
    public void testAuditLog() throws Exception {
        FileStoreTable table =
                createFileStoreTable(conf -> conf.set(CHANGELOG_PRODUCER, ChangelogProducer.INPUT));
        StreamTableWrite write = table.newWrite(commitUser);
        StreamTableCommit commit = table.newCommit(commitUser);

        // first commit
        write.write(rowDataWithKind(RowKind.INSERT, 1, 10, 100L));
        write.write(rowDataWithKind(RowKind.INSERT, 2, 20, 200L));
        commit.commit(0, write.prepareCommit(true, 0));

        // second commit
        write.write(rowDataWithKind(RowKind.UPDATE_AFTER, 1, 30, 300L));
        commit.commit(1, write.prepareCommit(true, 1));

        write.close();
        commit.close();

        AuditLogTable auditLogTable = new AuditLogTable(table);
        Function<InternalRow, String> rowDataToString =
                row ->
                        internalRowToString(
                                row,
                                DataTypes.ROW(
                                        DataTypes.STRING(),
                                        DataTypes.INT(),
                                        DataTypes.INT(),
                                        DataTypes.BIGINT()));
        PredicateBuilder predicateBuilder = new PredicateBuilder(auditLogTable.rowType());

        // Read all
        SnapshotReader snapshotReader = auditLogTable.newSnapshotReader();
        TableRead read = auditLogTable.newRead();
        List<String> result =
                getResult(read, toSplits(snapshotReader.read().dataSplits()), rowDataToString);
        assertThat(result)
                .containsExactlyInAnyOrder(
                        "+I[+I, 2, 20, 200]", "+I[+U, 1, 30, 300]", "+I[+I, 1, 10, 100]");

        // Read by filter row kind (No effect)
        Predicate rowKindEqual = predicateBuilder.equal(0, BinaryString.fromString("+I"));
        snapshotReader = auditLogTable.newSnapshotReader().withFilter(rowKindEqual);
        read = auditLogTable.newRead().withFilter(rowKindEqual);
        result = getResult(read, toSplits(snapshotReader.read().dataSplits()), rowDataToString);
        assertThat(result)
                .containsExactlyInAnyOrder(
                        "+I[+I, 2, 20, 200]", "+I[+U, 1, 30, 300]", "+I[+I, 1, 10, 100]");

        // Read by filter
        snapshotReader =
                auditLogTable.newSnapshotReader().withFilter(predicateBuilder.equal(2, 10));
        read = auditLogTable.newRead().withFilter(predicateBuilder.equal(2, 10));
        result = getResult(read, toSplits(snapshotReader.read().dataSplits()), rowDataToString);
        assertThat(result).containsExactlyInAnyOrder("+I[+I, 1, 10, 100]");

        // Read by requiredType
        RowType rowType = auditLogTable.rowType();
        snapshotReader = auditLogTable.newSnapshotReader();
        read = auditLogTable.newRead().withReadType(rowType.project("a", "rowkind", "pt"));
        Function<InternalRow, String> projectToString1 =
                row ->
                        internalRowToString(
                                row,
                                DataTypes.ROW(
                                        DataTypes.INT(), DataTypes.STRING(), DataTypes.INT()));
        result = getResult(read, toSplits(snapshotReader.read().dataSplits()), projectToString1);
        assertThat(result)
                .containsExactlyInAnyOrder("+I[20, +I, 2]", "+I[30, +U, 1]", "+I[10, +I, 1]");

        // Read by requiredType without rowkind
        snapshotReader = auditLogTable.newSnapshotReader();
        read = auditLogTable.newRead().withReadType(rowType.project("a", "pt"));
        Function<InternalRow, String> projectToString2 =
                row -> internalRowToString(row, DataTypes.ROW(DataTypes.INT(), DataTypes.INT()));
        result = getResult(read, toSplits(snapshotReader.read().dataSplits()), projectToString2);
        assertThat(result).containsExactlyInAnyOrder("+I[20, 2]", "+I[30, 1]", "+I[10, 1]");
    }

    @Test
    public void testAggregationRemoveRecordOnDeleteThenInsert() throws Exception {
        RowType rowType =
                RowType.of(
                        new DataType[] {
                            DataTypes.INT(), DataTypes.INT(), DataTypes.INT(), DataTypes.INT()
                        },
                        new String[] {"pt", "a", "b", "c"});
        FileStoreTable table =
                createFileStoreTable(
                        options -> {
                            options.set("merge-engine", "aggregation");
                            options.set("aggregation.remove-record-on-delete", "true");
                            options.set("fields.b.aggregate-function", "sum");
                            options.set("fields.c.aggregate-function", "first_value");
                        },
                        rowType);
        Function<InternalRow, String> rowToString = row -> internalRowToString(row, rowType);
        SnapshotReader snapshotReader = table.newSnapshotReader();
        TableRead read = table.newRead();
        StreamTableWrite write = table.newWrite("");
        StreamTableCommit commit = table.newCommit("");

        write.write(GenericRow.of(1, 1, 10, 1));
        commit.commit(0, write.prepareCommit(true, 0));
        assertThat(getResult(read, toSplits(snapshotReader.read().dataSplits()), rowToString))
                .containsExactly("+I[1, 1, 10, 1]");

        // the delete removes the record, carrying the old image like a CDC delete
        write.write(GenericRow.ofKind(RowKind.DELETE, 1, 1, 10, 1));
        commit.commit(1, write.prepareCommit(true, 1));
        assertThat(getResult(read, toSplits(snapshotReader.read().dataSplits()), rowToString))
                .isEmpty();

        // later inserts start a new aggregation, the deleted values must not survive
        write.write(GenericRow.of(1, 1, 3, 7));
        commit.commit(2, write.prepareCommit(true, 2));
        write.write(GenericRow.of(1, 1, 4, 8));
        commit.commit(3, write.prepareCommit(true, 3));
        assertThat(getResult(read, toSplits(snapshotReader.read().dataSplits()), rowToString))
                .containsExactly("+I[1, 1, 7, 7]");

        write.close();
        commit.close();
    }

    @Test
    public void testNestedUpdateWithoutKeyRetractsOneOfTwoEqualRows() throws Exception {
        DataType itemType =
                DataTypes.ROW(
                        DataTypes.FIELD(10, "sku", DataTypes.INT()),
                        DataTypes.FIELD(11, "qty", DataTypes.INT()));
        RowType rowType =
                RowType.of(
                        new DataType[] {
                            DataTypes.INT(), DataTypes.INT(), DataTypes.ARRAY(itemType)
                        },
                        new String[] {"pt", "a", "items"});
        FileStoreTable table =
                createFileStoreTable(
                        options -> {
                            options.set("merge-engine", "aggregation");
                            options.set("fields.items.aggregate-function", "nested_update");
                        },
                        rowType);
        Function<InternalRow, String> rowToString =
                row -> {
                    InternalArray items = row.getArray(2);
                    List<String> values = new ArrayList<>();
                    for (int i = 0; i < items.size(); i++) {
                        InternalRow item = items.getRow(i, 2);
                        values.add(item.getInt(0) + ":" + item.getInt(1));
                    }
                    Collections.sort(values);
                    return row.getInt(1) + " " + values;
                };
        SnapshotReader snapshotReader = table.newSnapshotReader();
        TableRead read = table.newRead();
        StreamTableWrite write = table.newWrite("");
        StreamTableCommit commit = table.newCommit("");

        // two equal lines and another one for the same key
        write.write(GenericRow.of(1, 1, new GenericArray(new Object[] {GenericRow.of(1, 2)})));
        write.write(GenericRow.of(1, 1, new GenericArray(new Object[] {GenericRow.of(1, 2)})));
        write.write(GenericRow.of(1, 1, new GenericArray(new Object[] {GenericRow.of(2, 5)})));
        commit.commit(0, write.prepareCommit(true, 0));
        assertThat(getResult(read, toSplits(snapshotReader.read().dataSplits()), rowToString))
                .containsExactly("1 [1:2, 1:2, 2:5]");

        // an update retracts one of the equal lines
        write.write(
                GenericRow.ofKind(
                        RowKind.UPDATE_BEFORE,
                        1,
                        1,
                        new GenericArray(new Object[] {GenericRow.of(1, 2)})));
        commit.commit(1, write.prepareCommit(true, 1));
        assertThat(getResult(read, toSplits(snapshotReader.read().dataSplits()), rowToString))
                .containsExactly("1 [1:2, 2:5]");

        write.close();
        commit.close();
    }

    @Test
    public void testAggregationRemoveRecordOnDelete() throws Exception {
        RowType rowType =
                RowType.of(
                        new DataType[] {
                            DataTypes.INT(), DataTypes.INT(), DataTypes.INT(), DataTypes.INT()
                        },
                        new String[] {"pt", "a", "b", "c"});
        FileStoreTable table =
                createFileStoreTable(
                        options -> {
                            options.set("merge-engine", "aggregation");
                            options.set("aggregation.remove-record-on-delete", "true");
                        },
                        rowType);
        Function<InternalRow, String> rowToString = row -> internalRowToString(row, rowType);
        SnapshotReader snapshotReader = table.newSnapshotReader();
        TableRead read = table.newRead();
        StreamTableWrite write = table.newWrite("");
        StreamTableCommit commit = table.newCommit("");
        // 1. Inserts
        write.write(GenericRow.of(1, 1, 3, 3));
        write.write(GenericRow.of(1, 1, 1, 1));
        write.write(GenericRow.of(1, 1, 2, 2));
        commit.commit(0, write.prepareCommit(true, 0));
        List<String> result =
                getResult(read, toSplits(snapshotReader.read().dataSplits()), rowToString);
        assertThat(result).containsExactlyInAnyOrder("+I[1, 1, 2, 2]");

        // 2. Update Before: retract
        write.write(GenericRow.ofKind(RowKind.UPDATE_BEFORE, 1, 1, 2, 2));
        commit.commit(1, write.prepareCommit(true, 1));
        result = getResult(read, toSplits(snapshotReader.read().dataSplits()), rowToString);
        assertThat(result).containsExactly("+I[1, 1, NULL, NULL]");

        // 3. Update After
        write.write(GenericRow.ofKind(RowKind.UPDATE_AFTER, 1, 1, 2, 3));
        commit.commit(2, write.prepareCommit(true, 2));
        result = getResult(read, toSplits(snapshotReader.read().dataSplits()), rowToString);
        assertThat(result).containsExactlyInAnyOrder("+I[1, 1, 2, 3]");

        // 4. Retracts
        write.write(GenericRow.ofKind(RowKind.DELETE, 1, 1, 2, 3));
        commit.commit(3, write.prepareCommit(true, 3));
        result = getResult(read, toSplits(snapshotReader.read().dataSplits()), rowToString);
        assertThat(result).isEmpty();

        // 5. Inserts
        write.write(GenericRow.of(1, 1, 2, 2));
        commit.commit(4, write.prepareCommit(true, 4));
        result = getResult(read, toSplits(snapshotReader.read().dataSplits()), rowToString);
        assertThat(result).containsExactlyInAnyOrder("+I[1, 1, 2, 2]");

        write.close();
        commit.close();
    }

    @Test
    public void testAggregationRemoveRecordOnDeleteWithoutInsertData() throws Exception {
        RowType rowType =
                RowType.of(
                        new DataType[] {
                            DataTypes.INT(), DataTypes.INT(), DataTypes.INT(), DataTypes.INT()
                        },
                        new String[] {"pt", "a", "b", "c"});
        FileStoreTable table =
                createFileStoreTable(
                        options -> {
                            options.set("merge-engine", "aggregation");
                            options.set("aggregation.remove-record-on-delete", "true");
                        },
                        rowType);

        // delete twice to trigger merge when read
        try (StreamTableWrite write = table.newWrite("");
                StreamTableCommit commit = table.newCommit("")) {
            write.write(GenericRow.ofKind(RowKind.DELETE, 1, 1, 2, 2));
            commit.commit(0, write.prepareCommit(true, 0));
            write.write(GenericRow.ofKind(RowKind.DELETE, 1, 1, 2, 2));
            commit.commit(1, write.prepareCommit(true, 1));
        }

        // read auditLog table
        ReadBuilder builder = new AuditLogTable(table).newReadBuilder();
        try (RecordReader<InternalRow> reader =
                builder.newRead().createReader(builder.newScan().plan())) {
            reader.forEachRemaining(
                    row -> {
                        assertThat(row.getString(0).toString()).isEqualTo("-D");
                        assertThat(row.isNullAt(1)).isFalse();
                        assertThat(row.getInt(1)).isEqualTo(1);
                    });
        }
    }

    @Test
    public void testPartialUpdateRemoveRecordOnDelete() throws Exception {
        RowType rowType =
                RowType.of(
                        new DataType[] {
                            DataTypes.INT(), DataTypes.INT(), DataTypes.INT(), DataTypes.INT()
                        },
                        new String[] {"pt", "a", "b", "c"});
        FileStoreTable table =
                createFileStoreTable(
                        options -> {
                            options.set("merge-engine", "partial-update");
                            options.set("partial-update.remove-record-on-delete", "true");
                        },
                        rowType);
        Function<InternalRow, String> rowToString = row -> internalRowToString(row, rowType);
        SnapshotReader snapshotReader = table.newSnapshotReader();
        TableRead read = table.newRead();
        StreamTableWrite write = table.newWrite("");
        StreamTableCommit commit = table.newCommit("");
        // 1. Inserts
        write.write(GenericRow.of(1, 1, 3, 3));
        write.write(GenericRow.of(1, 1, 1, 1));
        write.write(GenericRow.of(1, 1, 2, 2));
        commit.commit(0, write.prepareCommit(true, 0));
        List<String> result =
                getResult(read, toSplits(snapshotReader.read().dataSplits()), rowToString);
        assertThat(result).containsExactlyInAnyOrder("+I[1, 1, 2, 2]");

        // 2. Update Before, a lone -U removes the row
        write.write(GenericRow.ofKind(RowKind.UPDATE_BEFORE, 1, 1, 2, 2));
        commit.commit(1, write.prepareCommit(true, 1));
        result = getResult(read, toSplits(snapshotReader.read().dataSplits()), rowToString);
        assertThat(result).isEmpty();

        // 3. Update After
        write.write(GenericRow.ofKind(RowKind.UPDATE_AFTER, 1, 1, 2, 3));
        commit.commit(2, write.prepareCommit(true, 2));
        result = getResult(read, toSplits(snapshotReader.read().dataSplits()), rowToString);
        assertThat(result).containsExactlyInAnyOrder("+I[1, 1, 2, 3]");

        // 4. Retracts
        write.write(GenericRow.ofKind(RowKind.DELETE, 1, 1, 2, 3));
        commit.commit(3, write.prepareCommit(true, 3));
        result = getResult(read, toSplits(snapshotReader.read().dataSplits()), rowToString);
        assertThat(result).isEmpty();

        // 5. Inserts
        write.write(GenericRow.of(1, 1, 2, 2));
        commit.commit(4, write.prepareCommit(true, 4));
        result = getResult(read, toSplits(snapshotReader.read().dataSplits()), rowToString);
        assertThat(result).containsExactlyInAnyOrder("+I[1, 1, 2, 2]");

        write.close();
        commit.close();
    }

    @Test
    public void testPartialUpdateRemoveRecordOnDeleteThenInsert() throws Exception {
        RowType rowType =
                RowType.of(
                        new DataType[] {
                            DataTypes.INT(), DataTypes.INT(), DataTypes.INT(), DataTypes.INT()
                        },
                        new String[] {"pt", "a", "b", "c"});
        FileStoreTable table =
                createFileStoreTable(
                        options -> {
                            options.set("merge-engine", "partial-update");
                            options.set("partial-update.remove-record-on-delete", "true");
                        },
                        rowType);
        Function<InternalRow, String> rowToString = row -> internalRowToString(row, rowType);
        SnapshotReader snapshotReader = table.newSnapshotReader();
        TableRead read = table.newRead();
        StreamTableWrite write = table.newWrite("");
        StreamTableCommit commit = table.newCommit("");

        write.write(GenericRow.of(1, 1, 10, 1));
        commit.commit(0, write.prepareCommit(false, 0));
        // the delete removes the record, carrying the old image like a CDC delete
        write.write(GenericRow.ofKind(RowKind.DELETE, 1, 1, 10, 1));
        commit.commit(1, write.prepareCommit(false, 1));
        assertThat(getResult(read, toSplits(snapshotReader.read().dataSplits()), rowToString))
                .isEmpty();

        // a later insert starts a new row, the deleted value of b must not survive
        write.write(GenericRow.of(1, 1, null, 7));
        commit.commit(2, write.prepareCommit(false, 2));
        assertThat(getResult(read, toSplits(snapshotReader.read().dataSplits()), rowToString))
                .containsExactly("+I[1, 1, NULL, 7]");

        write.compact(binaryRow(1), 0, true);
        commit.commit(3, write.prepareCommit(true, 3));
        assertThat(getResult(read, toSplits(snapshotReader.read().dataSplits()), rowToString))
                .containsExactly("+I[1, 1, NULL, 7]");

        write.close();
        commit.close();
    }

    @Test
    public void testPartialUpdateRemoveRecordOnDeleteWithUpdateBeforeAcrossFlushes()
            throws Exception {
        RowType rowType =
                RowType.of(
                        new DataType[] {
                            DataTypes.INT(), DataTypes.INT(), DataTypes.INT(), DataTypes.INT()
                        },
                        new String[] {"pt", "a", "b", "c"});
        FileStoreTable table =
                createFileStoreTable(
                        options -> {
                            options.set("merge-engine", "partial-update");
                            options.set("partial-update.remove-record-on-delete", "true");
                            // no compaction, so every flushed file is merged again on read
                            options.set("write-only", "true");
                        },
                        rowType);
        Function<InternalRow, String> rowToString = row -> internalRowToString(row, rowType);
        SnapshotReader snapshotReader = table.newSnapshotReader();
        TableRead read = table.newRead();
        StreamTableWrite write = table.newWrite("");
        StreamTableCommit commit = table.newCommit("");

        // 1. Another writer fills c = 20 for all keys
        for (int a = 1; a <= 7; a++) {
            write.write(GenericRow.of(1, a, null, 20));
        }
        commit.commit(0, write.prepareCommit(true, 0));

        // 2. One commit, the write buffer is flushed by write.compact(..., false):
        // a = 1: +I, -U, +U of b in one write buffer
        // a = 2: +I, -U, flush, +U
        // a = 3: +I, flush, -U, flush, +U
        // a = 4: +I, -U in one write buffer, no +U
        // a = 5: +I, flush, -U, no +U
        // a = 6: +I, -U, flush, the other writer writes c = 30
        // a = 7: +I, -U and the other writer's c = 30 in one write buffer
        write.write(GenericRow.of(1, 1, 10, null));
        write.write(GenericRow.ofKind(RowKind.UPDATE_BEFORE, 1, 1, 10, null));
        write.write(GenericRow.ofKind(RowKind.UPDATE_AFTER, 1, 1, 11, null));
        write.write(GenericRow.of(1, 2, 10, null));
        write.write(GenericRow.ofKind(RowKind.UPDATE_BEFORE, 1, 2, 10, null));
        write.write(GenericRow.of(1, 3, 10, null));
        write.write(GenericRow.of(1, 4, 10, null));
        write.write(GenericRow.ofKind(RowKind.UPDATE_BEFORE, 1, 4, 10, null));
        write.write(GenericRow.of(1, 5, 10, null));
        write.write(GenericRow.of(1, 6, 10, null));
        write.write(GenericRow.ofKind(RowKind.UPDATE_BEFORE, 1, 6, 10, null));
        write.write(GenericRow.of(1, 7, 10, null));
        write.write(GenericRow.ofKind(RowKind.UPDATE_BEFORE, 1, 7, 10, null));
        write.write(GenericRow.of(1, 7, null, 30));
        write.compact(binaryRow(1), 0, false);
        write.write(GenericRow.ofKind(RowKind.UPDATE_AFTER, 1, 2, 11, null));
        write.write(GenericRow.ofKind(RowKind.UPDATE_BEFORE, 1, 3, 10, null));
        write.write(GenericRow.ofKind(RowKind.UPDATE_BEFORE, 1, 5, 10, null));
        write.write(GenericRow.of(1, 6, null, 30));
        write.compact(binaryRow(1), 0, false);
        write.write(GenericRow.ofKind(RowKind.UPDATE_AFTER, 1, 3, 11, null));
        commit.commit(1, write.prepareCommit(true, 1));

        // The expected rows are those of a = 1, 4 and 7, whose records meet in one write
        // buffer: -U keeps c, +U or the other writer's +I brings the row back, and a key that
        // ends with -U is removed. The flushed keys must read the same.
        List<String> result =
                getResult(read, toSplits(snapshotReader.read().dataSplits()), rowToString);
        assertThat(result)
                .containsExactlyInAnyOrder(
                        "+I[1, 1, 11, 20]",
                        "+I[1, 2, 11, 20]",
                        "+I[1, 3, 11, 20]",
                        "+I[1, 6, 10, 30]",
                        "+I[1, 7, 10, 30]");

        write.close();
        commit.close();
    }

    @Test
    public void testPartialUpdateRemoveRecordOnDeleteMixedDeleteAndUpdateBeforeAcrossFlushes()
            throws Exception {
        RowType rowType =
                RowType.of(
                        new DataType[] {
                            DataTypes.INT(), DataTypes.INT(), DataTypes.INT(), DataTypes.INT()
                        },
                        new String[] {"pt", "a", "b", "c"});
        FileStoreTable table =
                createFileStoreTable(
                        options -> {
                            options.set("merge-engine", "partial-update");
                            options.set("partial-update.remove-record-on-delete", "true");
                            // no compaction, so every flushed file is merged again on read
                            options.set("write-only", "true");
                        },
                        rowType);
        Function<InternalRow, String> rowToString = row -> internalRowToString(row, rowType);
        SnapshotReader snapshotReader = table.newSnapshotReader();
        TableRead read = table.newRead();
        StreamTableWrite write = table.newWrite("");
        StreamTableCommit commit = table.newCommit("");

        // 1. Another writer fills c = 20 for both keys
        write.write(GenericRow.of(1, 1, null, 20));
        write.write(GenericRow.of(1, 2, null, 20));
        commit.commit(0, write.prepareCommit(true, 0));

        // 2. One commit with the same records for both keys and different flush points:
        // a = 1: -D, +I, -U in one write buffer, flush, +U
        // a = 2: -D, +I, flush, -U, flush, +U
        write.write(GenericRow.ofKind(RowKind.DELETE, 1, 1, 5, null));
        write.write(GenericRow.of(1, 1, 10, null));
        write.write(GenericRow.ofKind(RowKind.UPDATE_BEFORE, 1, 1, 10, null));
        write.write(GenericRow.ofKind(RowKind.DELETE, 1, 2, 5, null));
        write.write(GenericRow.of(1, 2, 10, null));
        write.compact(binaryRow(1), 0, false);
        write.write(GenericRow.ofKind(RowKind.UPDATE_AFTER, 1, 1, 11, null));
        write.write(GenericRow.ofKind(RowKind.UPDATE_BEFORE, 1, 2, 10, null));
        write.compact(binaryRow(1), 0, false);
        write.write(GenericRow.ofKind(RowKind.UPDATE_AFTER, 1, 2, 11, null));
        commit.commit(1, write.prepareCommit(true, 1));

        // Both layouts preserve c = 20. The buffered INSERT clears the pending DELETE,
        // so the later UPDATE_BEFORE preserves fields supplied by the other writer.
        List<String> result =
                getResult(read, toSplits(snapshotReader.read().dataSplits()), rowToString);
        assertThat(result).containsExactlyInAnyOrder("+I[1, 1, 11, 20]", "+I[1, 2, 11, 20]");

        write.close();
        commit.close();
    }

    @Test
    public void testPartialUpdateRemoveRecordOnDeleteMinorCompactionKeepsOlderColumn()
            throws Exception {
        RowType rowType =
                RowType.of(
                        new DataType[] {
                            DataTypes.INT(), DataTypes.INT(), DataTypes.INT(), DataTypes.INT()
                        },
                        new String[] {"pt", "a", "b", "c"});
        FileStoreTable table =
                createFileStoreTable(
                        options -> {
                            options.set("merge-engine", "partial-update");
                            options.set("partial-update.remove-record-on-delete", "true");
                            options.set(CoreOptions.NUM_LEVELS, 3);
                            options.set(CoreOptions.NUM_SORTED_RUNS_COMPACTION_TRIGGER, 3);
                        },
                        rowType);
        FileStoreTable writeOnlyTable =
                table.copy(singletonMap(CoreOptions.WRITE_ONLY.key(), "true"));
        Function<InternalRow, String> rowToString = row -> internalRowToString(row, rowType);

        // 1. Build a large level-2 file containing c = 20 from another writer for keys 1 and 2,
        // plus filler keys so minor compaction rewrites L0 -> L1 without including level 2.
        try (StreamTableWrite write = writeOnlyTable.newWrite(commitUser);
                StreamTableCommit commit = writeOnlyTable.newCommit(commitUser)) {
            write.write(GenericRow.of(1, 1, null, 20));
            write.write(GenericRow.of(1, 2, null, 20));
            for (int key = 100; key < 600; key++) {
                write.write(GenericRow.of(1, key, key, key));
            }
            commit.commit(0, write.prepareCommit(true, 0));
        }
        compactPartition(table, 1, true);

        List<DataFileMeta> files = currentDataFiles(table);
        assertThat(files).singleElement().satisfies(file -> assertThat(file.level()).isEqualTo(2));
        String olderFileName = files.get(0).fileName();

        // 2. Write two small L0 files so minor compaction must merge them via
        // PartialUpdateMergeFunction: key 1 ends with +I then -U; key 2 has only -U records.
        try (StreamTableWrite write = writeOnlyTable.newWrite(commitUser);
                StreamTableCommit commit = writeOnlyTable.newCommit(commitUser)) {
            write.write(GenericRow.of(1, 1, 10, null));
            write.write(GenericRow.ofKind(RowKind.UPDATE_BEFORE, 1, 2, 10, null));
            commit.commit(2, write.prepareCommit(true, 2));

            write.write(GenericRow.ofKind(RowKind.UPDATE_BEFORE, 1, 1, 10, null));
            write.write(GenericRow.ofKind(RowKind.UPDATE_BEFORE, 1, 2, 12, null));
            commit.commit(3, write.prepareCommit(true, 3));
        }

        assertThat(currentDataFiles(table))
                .extracting(DataFileMeta::level)
                .containsExactlyInAnyOrder(0, 0, 2);

        // 3. Minor compaction rewrites the two L0 files into level 1 while leaving the level-2
        // file untouched outside the compaction. Both retractions stay as UPDATE_BEFORE.
        compactPartition(table, 4, false);

        files = currentDataFiles(table);
        assertThat(files).hasSize(2);
        assertThat(files)
                .anySatisfy(
                        file -> {
                            assertThat(file.level()).isEqualTo(2);
                            assertThat(file.fileName()).isEqualTo(olderFileName);
                        });
        assertThat(files)
                .anySatisfy(
                        file -> {
                            assertThat(file.level()).isEqualTo(1);
                            assertThat(file.rowCount()).isEqualTo(2L);
                            assertThat(file.deleteRowCount()).contains(2L);
                        });

        // Keys 1 and 2 remain hidden after the minor compaction, while level-2 filler keys stay
        // readable.
        List<String> afterMinorCompaction =
                getResult(
                        table.newRead(),
                        toSplits(table.newSnapshotReader().read().dataSplits()),
                        rowToString);
        assertThat(afterMinorCompaction)
                .noneMatch(row -> row.startsWith("+I[1, 1,") || row.startsWith("+I[1, 2,"))
                .contains("+I[1, 100, 100, 100]");

        // 4. A later partial update restores keys 1 and 2 together with c = 20 from the untouched
        // level-2 file.
        try (StreamTableWrite write = writeOnlyTable.newWrite(commitUser);
                StreamTableCommit commit = writeOnlyTable.newCommit(commitUser)) {
            write.write(GenericRow.ofKind(RowKind.UPDATE_AFTER, 1, 1, 11, null));
            write.write(GenericRow.ofKind(RowKind.UPDATE_AFTER, 1, 2, 22, null));
            commit.commit(5, write.prepareCommit(true, 5));
        }

        List<String> afterRestore =
                getResult(
                        table.newRead(),
                        toSplits(table.newSnapshotReader().read().dataSplits()),
                        rowToString);
        assertThat(afterRestore).hasSize(502).contains("+I[1, 1, 11, 20]", "+I[1, 2, 22, 20]");
    }

    @Test
    public void testPartialUpdateRemoveRecordOnDeleteWithSequenceField() throws Exception {
        RowType rowType =
                RowType.of(
                        new DataType[] {
                            DataTypes.INT(),
                            DataTypes.INT(),
                            DataTypes.INT(),
                            DataTypes.INT(),
                            DataTypes.INT()
                        },
                        new String[] {"pt", "a", "version", "v1", "v2"});
        FileStoreTable table =
                createFileStoreTable(
                        options -> {
                            options.set("merge-engine", "partial-update");
                            options.set("partial-update.remove-record-on-delete", "true");
                            options.set("sequence.field", "version");
                            options.set("write-only", "true");
                        },
                        rowType);
        Function<InternalRow, String> rowToString = row -> internalRowToString(row, rowType);

        // 1. Commit baseline rows:
        // a = 1: v20 with v1 = 200, v2 = NULL (interleaved-version case)
        // a = 2: v10 with v1 = 200, v2 = 5 (lone -U must be ignored with sequence.field)
        // a = 3: v10 with v1 = 300, v2 = 6 (-D must still remove the whole row)
        try (StreamTableWrite write = table.newWrite(commitUser);
                StreamTableCommit commit = table.newCommit(commitUser)) {
            write.write(GenericRow.of(1, 1, 20, 200, null));
            write.write(GenericRow.of(1, 2, 10, 200, 5));
            write.write(GenericRow.of(1, 3, 10, 300, 6));
            commit.commit(0, write.prepareCommit(true, 0));

            // 2. For a = 1, flush +I(v5, NULL, 5), -U(v10, 100, NULL), -U(v30, NULL, 7) in one
            // buffer. Because sequence.field is configured, -U records are ignored so the flushed
            // file keeps +I(v5, NULL, 5) instead of emitting a v30 retraction carrying stale
            // v1 = 100 over the committed v20 value v1 = 200.
            write.write(GenericRow.of(1, 1, 5, null, 5));
            write.write(GenericRow.ofKind(RowKind.UPDATE_BEFORE, 1, 1, 10, 100, null));
            write.write(GenericRow.ofKind(RowKind.UPDATE_BEFORE, 1, 1, 30, null, 7));
            write.write(GenericRow.ofKind(RowKind.UPDATE_BEFORE, 1, 2, 20, 200, 5));
            write.write(GenericRow.ofKind(RowKind.DELETE, 1, 3, 20, 300, 6));
            commit.commit(1, write.prepareCommit(true, 1));

            // 3. Apply a later update for a = 1 at v40.
            write.write(GenericRow.ofKind(RowKind.UPDATE_AFTER, 1, 1, 40, null, 9));
            commit.commit(2, write.prepareCommit(true, 2));
        }

        // With sequence.field set, -U records are ignored and only -D removes a row: a = 1 merges
        // v5, v20, and v40 into (40, 200, 9), a = 2 stays at (10, 200, 5), and a = 3 is removed.
        List<String> beforeCompaction =
                getResult(
                        table.newRead(),
                        toSplits(table.newSnapshotReader().read().dataSplits()),
                        rowToString);
        assertThat(beforeCompaction)
                .containsExactlyInAnyOrder("+I[1, 1, 40, 200, 9]", "+I[1, 2, 10, 200, 5]");

        // Full compaction must preserve the exact same result.
        FileStoreTable compactTable =
                table.copy(singletonMap(CoreOptions.WRITE_ONLY.key(), "false"));
        compactPartition(compactTable, 3, true);
        assertThat(currentDataFiles(table))
                .singleElement()
                .satisfies(file -> assertThat(file.level()).isPositive());

        List<String> afterCompaction =
                getResult(
                        table.newRead(),
                        toSplits(table.newSnapshotReader().read().dataSplits()),
                        rowToString);
        assertThat(afterCompaction)
                .containsExactlyInAnyOrder("+I[1, 1, 40, 200, 9]", "+I[1, 2, 10, 200, 5]");
    }

    @Test
    public void testPartialUpdateRemoveRecordOnDeleteWithSnapshotSequenceOrdering()
            throws Exception {
        RowType rowType =
                RowType.of(
                        new DataType[] {DataTypes.INT(), DataTypes.INT(), DataTypes.INT()},
                        new String[] {"pt", "a", "b"});
        FileStoreTable table =
                createFileStoreTable(
                        options -> {
                            options.set("merge-engine", "partial-update");
                            options.set("partial-update.remove-record-on-delete", "true");
                            options.set("sequence.snapshot-ordering", "true");
                            options.set("write-only", "true");
                        },
                        rowType);
        Function<InternalRow, String> rowToString = row -> internalRowToString(row, rowType);

        // 1. Commit into one snapshot:
        // a = 1: +I(1, 10), -U(1, 10) in one write buffer
        // a = 2: +I(2, 10), flush, -U(2, 10) across two APPEND files in the same snapshot
        // a = 3: +I(3, 10) (for cross-snapshot lone -U in snapshot 2)
        // a = 4: +I(4, 10) (for cross-snapshot -D in snapshot 2)
        try (StreamTableWrite write = table.newWrite(commitUser);
                StreamTableCommit commit = table.newCommit(commitUser)) {
            write.write(GenericRow.of(1, 1, 10));
            write.write(GenericRow.ofKind(RowKind.UPDATE_BEFORE, 1, 1, 10));
            write.write(GenericRow.of(1, 2, 10));
            write.write(GenericRow.of(1, 3, 10));
            write.write(GenericRow.of(1, 4, 10));
            write.compact(binaryRow(1), 0, false);
            write.write(GenericRow.ofKind(RowKind.UPDATE_BEFORE, 1, 2, 10));
            commit.commit(0, write.prepareCommit(true, 0));
        }

        // Verify two APPEND files were flushed in snapshot 1 and both single-buffer (a = 1) and
        // cross-flush (a = 2) layouts read the same rows because -U is ignored under
        // sequence.snapshot-ordering = true (matching master semantics).
        assertThat(currentDataFiles(table)).hasSize(2);
        List<String> afterSnapshot1 =
                getResult(
                        table.newRead(),
                        toSplits(table.newSnapshotReader().read().dataSplits()),
                        rowToString);
        assertThat(afterSnapshot1)
                .containsExactlyInAnyOrder(
                        "+I[1, 1, 10]", "+I[1, 2, 10]", "+I[1, 3, 10]", "+I[1, 4, 10]");

        // 2. In a later snapshot, a lone -U for a = 3 stays ignored while -D for a = 4 still
        // removes the whole row.
        try (StreamTableWrite write = table.newWrite(commitUser);
                StreamTableCommit commit = table.newCommit(commitUser)) {
            write.write(GenericRow.ofKind(RowKind.UPDATE_BEFORE, 1, 3, 10));
            write.write(GenericRow.ofKind(RowKind.DELETE, 1, 4, 10));
            commit.commit(1, write.prepareCommit(true, 1));
        }

        List<String> beforeCompaction =
                getResult(
                        table.newRead(),
                        toSplits(table.newSnapshotReader().read().dataSplits()),
                        rowToString);
        assertThat(beforeCompaction)
                .containsExactlyInAnyOrder("+I[1, 1, 10]", "+I[1, 2, 10]", "+I[1, 3, 10]");

        // 3. Dedicated full compaction must preserve the exact same result.
        FileStoreTable compactTable =
                table.copy(singletonMap(CoreOptions.WRITE_ONLY.key(), "false"));
        compactPartition(compactTable, 2, true);
        assertThat(currentDataFiles(table))
                .singleElement()
                .satisfies(file -> assertThat(file.level()).isPositive());

        List<String> afterCompaction =
                getResult(
                        table.newRead(),
                        toSplits(table.newSnapshotReader().read().dataSplits()),
                        rowToString);
        assertThat(afterCompaction)
                .containsExactlyInAnyOrder("+I[1, 1, 10]", "+I[1, 2, 10]", "+I[1, 3, 10]");
    }

    @Test
    public void testPartialUpdateRemoveRecordOnDeleteResetAfterDeleteVsKeepAfterUpdateBefore()
            throws Exception {
        RowType rowType =
                RowType.of(
                        new DataType[] {
                            DataTypes.INT(), DataTypes.INT(), DataTypes.INT(), DataTypes.INT()
                        },
                        new String[] {"pt", "a", "b", "c"});
        FileStoreTable table =
                createFileStoreTable(
                        options -> {
                            options.set("merge-engine", "partial-update");
                            options.set("partial-update.remove-record-on-delete", "true");
                            options.set("write-only", "true");
                        },
                        rowType);
        Function<InternalRow, String> rowToString = row -> internalRowToString(row, rowType);

        // 1. Seed baseline rows with both b = 10 and c = 100 for all four keys.
        try (StreamTableWrite write = table.newWrite(commitUser);
                StreamTableCommit commit = table.newCommit(commitUser)) {
            for (int a = 1; a <= 4; a++) {
                write.write(GenericRow.of(1, a, 10, 100));
            }
            commit.commit(0, write.prepareCommit(true, 0));

            // 2. Remove all four keys through different paths:
            // a = 1: real -D
            // a = 2: real -D followed by -U in the same write buffer
            // a = 3: real -D followed by -U in a separate commit
            // a = 4: pure -U retraction
            write.write(GenericRow.ofKind(RowKind.DELETE, 1, 1, 10, 100));
            write.write(GenericRow.ofKind(RowKind.DELETE, 1, 2, 10, 100));
            write.write(GenericRow.ofKind(RowKind.UPDATE_BEFORE, 1, 2, 15, null));
            write.write(GenericRow.ofKind(RowKind.DELETE, 1, 3, 10, 100));
            write.write(GenericRow.ofKind(RowKind.UPDATE_BEFORE, 1, 4, 10, null));
            commit.commit(1, write.prepareCommit(true, 1));

            write.write(GenericRow.ofKind(RowKind.UPDATE_BEFORE, 1, 3, 15, null));
            commit.commit(2, write.prepareCommit(true, 2));
        }

        assertThat(
                        getResult(
                                table.newRead(),
                                toSplits(table.newSnapshotReader().read().dataSplits()),
                                rowToString))
                .isEmpty();

        // 3. Later inserts after real DELETE (a = 1, 2, 3) start a new row with b = NULL, while a
        // later partial update after pure -U (a = 4) preserves the other writer's c = 100.
        try (StreamTableWrite write = table.newWrite(commitUser);
                StreamTableCommit commit = table.newCommit(commitUser)) {
            write.write(GenericRow.of(1, 1, null, 200));
            write.write(GenericRow.of(1, 2, null, 200));
            write.write(GenericRow.of(1, 3, null, 200));
            write.write(GenericRow.ofKind(RowKind.UPDATE_AFTER, 1, 4, 11, null));
            commit.commit(3, write.prepareCommit(true, 3));
        }

        List<String> beforeCompaction =
                getResult(
                        table.newRead(),
                        toSplits(table.newSnapshotReader().read().dataSplits()),
                        rowToString);
        assertThat(beforeCompaction)
                .containsExactlyInAnyOrder(
                        "+I[1, 1, NULL, 200]",
                        "+I[1, 2, NULL, 200]",
                        "+I[1, 3, NULL, 200]",
                        "+I[1, 4, 11, 100]");

        FileStoreTable compactTable =
                table.copy(singletonMap(CoreOptions.WRITE_ONLY.key(), "false"));
        compactPartition(compactTable, 4, true);
        List<String> afterCompaction =
                getResult(
                        table.newRead(),
                        toSplits(table.newSnapshotReader().read().dataSplits()),
                        rowToString);
        assertThat(afterCompaction)
                .containsExactlyInAnyOrder(
                        "+I[1, 1, NULL, 200]",
                        "+I[1, 2, NULL, 200]",
                        "+I[1, 3, NULL, 200]",
                        "+I[1, 4, 11, 100]");
    }

    @Test
    public void testPartialUpdateRemoveRecordOnSequenceGroup() throws Exception {
        RowType rowType =
                RowType.of(
                        new DataType[] {
                            DataTypes.INT(),
                            DataTypes.INT(),
                            DataTypes.INT(),
                            DataTypes.INT(),
                            DataTypes.INT(),
                            DataTypes.INT(),
                            DataTypes.INT()
                        },
                        new String[] {"pt", "a", "b", "seq1", "c", "d", "seq2"});
        FileStoreTable table =
                createFileStoreTable(
                        options -> {
                            options.set("merge-engine", "partial-update");
                            options.set("fields.seq1.sequence-group", "b");
                            options.set("fields.seq2.sequence-group", "c,d");
                            options.set("partial-update.remove-record-on-sequence-group", "seq2");
                        },
                        rowType);

        assertThatThrownBy(
                        () ->
                                createFileStoreTable(
                                        options -> {
                                            options.set("merge-engine", "partial-update");
                                            options.set("fields.seq1.sequence-group", "b");
                                            options.set("fields.seq2.sequence-group", "c,d");
                                            options.set(
                                                    "partial-update.remove-record-on-sequence-group",
                                                    "b");
                                        },
                                        rowType))
                .hasMessageContaining(
                        "field 'b' defined in 'partial-update.remove-record-on-sequence-group' option must be part of sequence groups");

        SnapshotReader snapshotReader = table.newSnapshotReader();
        TableRead read = table.newRead();
        StreamTableWrite write = table.newWrite("");
        StreamTableCommit commit = table.newCommit("");
        Function<InternalRow, String> rowToString = row -> internalRowToString(row, rowType);

        // 1. Inserts
        write.write(GenericRow.of(1, 1, 10, 1, 20, 20, 1));
        write.write(GenericRow.of(1, 1, 11, 2, 25, 25, 0));
        write.write(GenericRow.of(1, 1, 12, 1, 29, 29, 2));
        commit.commit(0, write.prepareCommit(true, 0));
        List<String> result =
                getResult(read, toSplits(snapshotReader.read().dataSplits()), rowToString);
        assertThat(result).containsExactlyInAnyOrder("+I[1, 1, 11, 2, 29, 29, 2]");

        // 2. Update Before
        write.write(GenericRow.ofKind(RowKind.UPDATE_BEFORE, 1, 1, 11, 2, 29, 29, 2));
        commit.commit(1, write.prepareCommit(true, 1));
        result = getResult(read, toSplits(snapshotReader.read().dataSplits()), rowToString);
        assertThat(result).containsExactlyInAnyOrder("+I[1, 1, NULL, 2, NULL, NULL, 2]");

        // 3. Update After
        write.write(GenericRow.ofKind(RowKind.UPDATE_AFTER, 1, 1, 11, 2, 30, 30, 3));
        commit.commit(2, write.prepareCommit(true, 2));
        result = getResult(read, toSplits(snapshotReader.read().dataSplits()), rowToString);
        assertThat(result).containsExactlyInAnyOrder("+I[1, 1, 11, 2, 30, 30, 3]");

        // 4. Retracts
        write.write(GenericRow.ofKind(RowKind.DELETE, 1, 1, 12, 3, 30, 30, 2));
        commit.commit(3, write.prepareCommit(true, 3));
        result = getResult(read, toSplits(snapshotReader.read().dataSplits()), rowToString);
        assertThat(result).containsExactlyInAnyOrder("+I[1, 1, NULL, 3, 30, 30, 3]");

        write.write(GenericRow.ofKind(RowKind.DELETE, 1, 1, 12, 2, 30, 31, 5));
        commit.commit(4, write.prepareCommit(true, 4));
        result = getResult(read, toSplits(snapshotReader.read().dataSplits()), rowToString);
        assertThat(result).isEmpty();

        // 5. Inserts
        write.write(GenericRow.of(1, 1, 11, 2, 30, 31, 6));
        commit.commit(5, write.prepareCommit(true, 5));
        result = getResult(read, toSplits(snapshotReader.read().dataSplits()), rowToString);
        assertThat(result).containsExactlyInAnyOrder("+I[1, 1, 11, 2, 30, 31, 6]");

        write.close();
        commit.close();
    }

    @Test
    public void testRenamePartialUpdateSequenceGroupDeleteField() throws Exception {
        RowType rowType =
                RowType.builder()
                        .field("pt", DataTypes.INT())
                        .field("a", DataTypes.INT())
                        .field("ts", DataTypes.INT())
                        .field("amount", DataTypes.INT())
                        .field("other_ts", DataTypes.INT())
                        .field("other_amount", DataTypes.INT())
                        .field("unused_ts", DataTypes.INT())
                        .build();
        FileStoreTable table =
                createFileStoreTable(
                        options -> {
                            options.set(MERGE_ENGINE, PARTIAL_UPDATE);
                            options.set("fields.ts.sequence-group", "amount");
                            options.set("fields.other_ts.sequence-group", "other_amount");
                            options.set(
                                    PARTIAL_UPDATE_REMOVE_RECORD_ON_SEQUENCE_GROUP, "ts,other_ts");
                        },
                        rowType);
        try (StreamTableWrite write = table.newWrite(commitUser);
                StreamTableCommit commit = table.newCommit(commitUser)) {
            write.write(GenericRow.of(1, 1, 100, 7, 100, 8, 15));
            commit.commit(0, write.prepareCommit(true, 0));
        }

        FileSystemSchemaManager schemaManager =
                new FileSystemSchemaManager(table.fileIO(), table.location());
        schemaManager.commitChanges(SchemaChange.renameColumn("ts", "event_time"));
        FileStoreTable reopened = FileStoreTableFactory.create(table.fileIO(), table.location());
        assertThat(reopened.rowType().getFieldNames())
                .containsExactly(
                        "pt", "a", "event_time", "amount", "other_ts", "other_amount", "unused_ts");
        assertThat(reopened.options())
                .containsEntry("fields.event_time.sequence-group", "amount")
                .containsEntry(
                        PARTIAL_UPDATE_REMOVE_RECORD_ON_SEQUENCE_GROUP.key(),
                        "event_time,other_ts");
        assertThatThrownBy(
                        () ->
                                schemaManager.commitChanges(
                                        SchemaChange.renameColumn("event_time", "unused_ts,")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Column 'unused_ts,' cannot be represented");
        assertThat(schemaManager.latest().get().id()).isEqualTo(reopened.schema().id());

        Function<InternalRow, String> rowToString =
                row -> internalRowToString(row, reopened.rowType());
        assertThat(getResult(reopened.newRead(), reopened.newScan().plan().splits(), rowToString))
                .containsExactly("+I[1, 1, 100, 7, 100, 8, 15]");

        try (StreamTableWrite write = reopened.newWrite(commitUser);
                StreamTableCommit commit = reopened.newCommit(commitUser)) {
            write.write(GenericRow.ofKind(RowKind.DELETE, 1, 1, 90, null, null, null, null));
            commit.commit(1, write.prepareCommit(true, 1));
            assertThat(
                            getResult(
                                    reopened.newRead(),
                                    reopened.newScan().plan().splits(),
                                    rowToString))
                    .containsExactly("+I[1, 1, 100, 7, 100, 8, 15]");

            write.write(GenericRow.ofKind(RowKind.DELETE, 1, 1, 101, null, null, null, null));
            commit.commit(2, write.prepareCommit(true, 2));
            assertThat(
                            getResult(
                                    reopened.newRead(),
                                    reopened.newScan().plan().splits(),
                                    rowToString))
                    .isEmpty();
        }
    }

    @Test
    public void testPartialUpdateWithAgg() throws Exception {
        RowType rowType =
                RowType.of(
                        new DataType[] {
                            DataTypes.INT(), DataTypes.INT(), DataTypes.INT(), DataTypes.INT()
                        },
                        new String[] {"pt", "a", "b", "c"});
        FileStoreTable table =
                createFileStoreTable(
                        options -> {
                            options.set("merge-engine", "partial-update");
                            options.set("fields.b.sequence-group", "c");
                            options.set("fields.c.aggregate-function", "sum");
                        },
                        rowType);
        Function<InternalRow, String> rowToString = row -> internalRowToString(row, rowType);
        SnapshotReader snapshotReader = table.newSnapshotReader();
        TableRead read = table.newRead();
        StreamTableWrite write = table.newWrite("");
        StreamTableCommit commit = table.newCommit("");
        // 1. inserts (b=3 is the sequence field, all rows have same b=3 so all accepted)
        write.write(GenericRow.of(1, 1, 3, 3));
        write.write(GenericRow.of(1, 1, 3, 1));
        write.write(GenericRow.of(1, 1, 3, 2));
        commit.commit(0, write.prepareCommit(true, 0));
        List<String> result =
                getResult(read, toSplits(snapshotReader.read().dataSplits()), rowToString);
        assertThat(result).containsExactlyInAnyOrder("+I[1, 1, 3, 6]");

        // 2. Update Before (b=3, same sequence)
        write.write(GenericRow.ofKind(RowKind.UPDATE_BEFORE, 1, 1, 3, 2));
        commit.commit(1, write.prepareCommit(true, 1));
        result = getResult(read, toSplits(snapshotReader.read().dataSplits()), rowToString);
        assertThat(result).containsExactlyInAnyOrder("+I[1, 1, 3, 4]");

        // 3. Update After (b=3, same sequence)
        write.write(GenericRow.ofKind(RowKind.UPDATE_AFTER, 1, 1, 3, 3));
        commit.commit(2, write.prepareCommit(true, 2));
        result = getResult(read, toSplits(snapshotReader.read().dataSplits()), rowToString);
        assertThat(result).containsExactlyInAnyOrder("+I[1, 1, 3, 7]");

        // 4. Retracts (b=3, same sequence)
        write.write(GenericRow.ofKind(RowKind.DELETE, 1, 1, 3, 3));
        commit.commit(3, write.prepareCommit(true, 3));
        result = getResult(read, toSplits(snapshotReader.read().dataSplits()), rowToString);
        assertThat(result).containsExactlyInAnyOrder("+I[1, 1, 3, 4]");
        write.close();
        commit.close();
    }

    @Test
    public void testAggMergeFunc() throws Exception {
        RowType rowType =
                RowType.of(
                        new DataType[] {
                            DataTypes.INT(), DataTypes.INT(), DataTypes.INT(), DataTypes.INT()
                        },
                        new String[] {"pt", "a", "b", "c"});
        FileStoreTable table =
                createFileStoreTable(
                        options -> {
                            options.set("merge-engine", "aggregation");
                            options.set("fields.b.aggregate-function", "sum");
                            options.set("fields.c.aggregate-function", "max");
                            options.set("fields.c.ignore-retract", "true");
                        },
                        rowType);
        Function<InternalRow, String> rowToString = row -> internalRowToString(row, rowType);
        SnapshotReader snapshotReader = table.newSnapshotReader();
        TableRead read = table.newRead();
        StreamTableWrite write = table.newWrite("");
        StreamTableCommit commit = table.newCommit("");

        // 1. inserts
        write.write(GenericRow.of(1, 1, 3, 3));
        write.write(GenericRow.of(1, 1, 1, 1));
        write.write(GenericRow.of(1, 1, 2, 2));
        commit.commit(0, write.prepareCommit(true, 0));

        List<String> result =
                getResult(read, toSplits(snapshotReader.read().dataSplits()), rowToString);
        assertThat(result).containsExactlyInAnyOrder("+I[1, 1, 6, 3]");

        // 2. Retracts
        write.write(GenericRow.ofKind(RowKind.UPDATE_BEFORE, 1, 1, 1, 1));
        write.write(GenericRow.ofKind(RowKind.UPDATE_BEFORE, 1, 1, 2, 2));
        write.write(GenericRow.ofKind(RowKind.DELETE, 1, 1, 1, 1));
        commit.commit(1, write.prepareCommit(true, 1));

        result = getResult(read, toSplits(snapshotReader.read().dataSplits()), rowToString);
        assertThat(result).containsExactlyInAnyOrder("+I[1, 1, 2, 3]");
        write.close();
        commit.close();
    }

    @Test
    public void testAggMergeFuncNotAllowRetract() throws Exception {
        RowType rowType =
                RowType.of(
                        new DataType[] {
                            DataTypes.INT(), DataTypes.INT(), DataTypes.INT(), DataTypes.INT()
                        },
                        new String[] {"pt", "a", "b", "c"});
        FileStoreTable table =
                createFileStoreTable(
                        options -> {
                            options.set("merge-engine", "aggregation");
                            options.set("fields.b.aggregate-function", "sum");
                            options.set("fields.c.aggregate-function", "max");
                        },
                        rowType);
        StreamTableWrite write = table.newWrite("");
        write.write(GenericRow.of(1, 1, 3, 3));
        write.write(GenericRow.ofKind(RowKind.UPDATE_BEFORE, 1, 1, 3, 3));
        assertThatThrownBy(() -> write.prepareCommit(true, 0))
                .hasMessageContaining(
                        "Aggregate function 'max' does not support retraction,"
                                + " If you allow this function to ignore retraction messages,"
                                + " you can configure 'fields.${field_name}.ignore-retract'='true'");
    }

    @Test
    public void testAggMergeFuncRetract() throws Exception {
        RowType rowType =
                RowType.of(
                        new DataType[] {
                            DataTypes.INT(), DataTypes.INT(), DataTypes.INT(), DataTypes.INT()
                        },
                        new String[] {"pt", "a", "b", "c"});
        FileStoreTable table =
                createFileStoreTable(
                        options -> options.set("merge-engine", "aggregation"), rowType);
        StreamTableWrite write = table.newWrite("");
        StreamTableCommit commit = table.newCommit("");
        write.write(GenericRow.of(1, 1, 3, 3));
        write.write(GenericRow.ofKind(RowKind.DELETE, 1, 1, null, 3));
        commit.commit(0, write.prepareCommit(true, 0));

        write.close();
        commit.close();

        ReadBuilder readBuilder = table.newReadBuilder();
        BiFunction<InternalRow, Integer, Integer> getField =
                (row, i) -> row.isNullAt(i) ? null : row.getInt(i);
        Function<InternalRow, String> toString =
                row ->
                        getField.apply(row, 0)
                                + "|"
                                + getField.apply(row, 1)
                                + "|"
                                + getField.apply(row, 2)
                                + "|"
                                + getField.apply(row, 3);
        assertThat(
                        getResult(
                                readBuilder.newRead(),
                                readBuilder.newScan().plan().splits(),
                                toString))
                .containsExactly("1|1|3|null");
    }

    @Test
    public void testFullCompactedRead() throws Exception {
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.FULL_COMPACTION_DELTA_COMMITS.key(), "2");
        options.put(CoreOptions.SCAN_MODE.key(), "compacted-full");
        options.put(BUCKET.key(), "1");
        FileStoreTable table = createFileStoreTable().copy(options);

        StreamWriteBuilder writeBuilder = table.newStreamWriteBuilder();
        StreamTableWrite write = writeBuilder.newWrite();
        StreamTableCommit commit = writeBuilder.newCommit();

        write.write(rowData(1, 10, 100L));
        commit.commit(0, write.prepareCommit(true, 0));

        ReadBuilder readBuilder = table.newReadBuilder();
        assertThat(
                        getResult(
                                readBuilder.newRead(),
                                readBuilder.newScan().plan().splits(),
                                BATCH_ROW_TO_STRING))
                .containsExactly("1|10|100|binary|varbinary|mapKey:mapVal|multiset");

        write.write(rowData(1, 10, 200L));
        commit.commit(1, write.prepareCommit(true, 1));

        write.compact(binaryRow(1), 0, true);
        commit.commit(2, write.prepareCommit(true, 2));

        write.write(rowData(1, 10, 300L));
        write.compact(binaryRow(1), 0, true);
        commit.commit(3, write.prepareCommit(true, 3));

        write.close();
        commit.close();

        assertThat(
                        getResult(
                                readBuilder.newRead(),
                                readBuilder.newScan().plan().splits(),
                                BATCH_ROW_TO_STRING))
                .containsExactly("1|10|200|binary|varbinary|mapKey:mapVal|multiset");
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testFileMonitorTableScan(boolean dvEnabled) throws Exception {
        FileStoreTable table =
                createFileStoreTable(options -> options.set(DELETION_VECTORS_ENABLED, dvEnabled));

        FileMonitorTable monitorTable = new FileMonitorTable(table);
        ReadBuilder readBuilder = monitorTable.newReadBuilder();
        StreamTableScan scan = readBuilder.newStreamScan();
        TableRead read = readBuilder.newRead();
        IOManager ioManager = IOManager.create(tempDir.toString());

        // 1. first write

        BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
        BatchTableWrite write = writeBuilder.newWrite();
        write.withIOManager(ioManager);
        BatchTableCommit commit = writeBuilder.newCommit();

        write.write(rowData(1, 10, 100L));
        write.write(rowData(1, 11, 101L));
        commit.commit(write.prepareCommit());

        List<InternalRow> results = new ArrayList<>();
        read.createReader(scan.plan()).forEachRemaining(results::add);
        read.createReader(scan.plan()).forEachRemaining(results::add);
        assertThat(results).hasSize(1);
        FileMonitorTable.FileChange change = FileMonitorTable.toFileChange(results.get(0));
        assertThat(change.beforeFiles()).hasSize(0);
        assertThat(change.dataFiles()).hasSize(1);
        results.clear();

        // 2. second write and compact

        write.close();
        commit.close();
        writeBuilder = table.newBatchWriteBuilder();
        write = writeBuilder.newWrite();
        write.withIOManager(ioManager);
        commit = writeBuilder.newCommit();
        write.write(rowData(1, 10, 100L));
        write.write(rowData(1, 11, 101L));
        write.compact(binaryRow(1), 0, true);
        commit.commit(write.prepareCommit());

        // 2.1 read add file

        read.createReader(scan.plan()).forEachRemaining(results::add);
        assertThat(results).hasSize(1);
        change = FileMonitorTable.toFileChange(results.get(0));
        assertThat(change.beforeFiles()).hasSize(0);
        assertThat(change.dataFiles()).hasSize(1);
        results.clear();

        // 2.2 read compact

        read.createReader(scan.plan()).forEachRemaining(results::add);
        assertThat(results).hasSize(1);
        change = FileMonitorTable.toFileChange(results.get(0));
        assertThat(change.beforeFiles()).hasSize(2);
        assertThat(change.dataFiles()).hasSize(1);
        results.clear();

        // 3 overwrite
        write.close();
        commit.close();
        writeBuilder = table.newBatchWriteBuilder().withOverwrite();
        write = writeBuilder.newWrite();
        write.withIOManager(ioManager);
        commit = writeBuilder.newCommit();
        write.write(rowData(1, 10, 100L));
        write.write(rowData(1, 11, 101L));
        commit.commit(write.prepareCommit());

        read.createReader(scan.plan()).forEachRemaining(results::add);
        assertThat(results).hasSize(1);
        change = FileMonitorTable.toFileChange(results.get(0));
        assertThat(change.beforeFiles()).hasSize(1);
        assertThat(change.dataFiles()).hasSize(1);

        write.close();
        commit.close();
    }

    @Test
    public void testReadOptimizedTable() throws Exception {
        // let max level has many files
        FileStoreTable table =
                createFileStoreTable(options -> options.set(TARGET_FILE_SIZE, new MemorySize(1)));
        StreamTableWrite write = table.newWrite(commitUser);
        StreamTableCommit commit = table.newCommit(commitUser);

        write.write(rowDataWithKind(RowKind.INSERT, 1, 10, 100L));
        write.write(rowDataWithKind(RowKind.INSERT, 2, 20, 200L));
        commit.commit(0, write.prepareCommit(true, 0));
        write.write(rowDataWithKind(RowKind.INSERT, 1, 11, 110L));
        write.write(rowDataWithKind(RowKind.INSERT, 2, 20, 201L));
        commit.commit(1, write.prepareCommit(true, 1));

        ReadOptimizedTable roTable = new ReadOptimizedTable(table);
        Function<InternalRow, String> rowDataToString =
                row ->
                        internalRowToString(
                                row,
                                DataTypes.ROW(
                                        DataTypes.INT(), DataTypes.INT(), DataTypes.BIGINT()));

        TableRead read = roTable.newRead();
        List<String> result = getResult(read, roTable.newScan().plan().splits(), rowDataToString);
        assertThat(result).isEmpty();

        write.compact(binaryRow(1), 0, true);
        commit.commit(2, write.prepareCommit(true, 2));

        result = getResult(read, roTable.newScan().plan().splits(), rowDataToString);
        assertThat(result).containsExactlyInAnyOrder("+I[1, 10, 100]", "+I[1, 11, 110]");

        write.write(rowDataWithKind(RowKind.INSERT, 1, 10, 101L));
        write.write(rowDataWithKind(RowKind.INSERT, 2, 21, 210L));
        write.compact(binaryRow(2), 0, true);
        commit.commit(3, write.prepareCommit(true, 3));

        result = getResult(read, roTable.newScan().plan().splits(), rowDataToString);
        assertThat(result)
                .containsExactlyInAnyOrder(
                        "+I[1, 10, 100]", "+I[1, 11, 110]", "+I[2, 20, 201]", "+I[2, 21, 210]");

        // test value filter on ro table

        PredicateBuilder builder = new PredicateBuilder(ROW_TYPE);
        Predicate filter = builder.equal(0, 2);

        // no value filter, return two files
        List<Split> splits = roTable.newScan().withFilter(filter).plan().splits();
        assertThat(splits).hasSize(1);
        assertThat(splits.get(0).convertToRawFiles().get()).hasSize(2);

        // with value filter, return one files
        filter = and(filter, builder.equal(2, 210L));
        splits = roTable.newScan().withFilter(filter).plan().splits();
        assertThat(splits).hasSize(1);
        assertThat(splits.get(0).convertToRawFiles().get()).hasSize(1);

        write.close();
        commit.close();
    }

    @Test
    public void testForceUpLevel0CompactionConsidersLevel2() throws Exception {
        FileStoreTable table =
                createFileStoreTable(
                        options -> {
                            options.set(CoreOptions.NUM_LEVELS, 3);
                            options.set(CoreOptions.NUM_SORTED_RUNS_COMPACTION_TRIGGER, 10);
                            options.set(CoreOptions.COMPACTION_FORCE_UP_LEVEL_0, true);
                        });
        FileStoreTable writeOnlyTable =
                table.copy(singletonMap(CoreOptions.WRITE_ONLY.key(), "true"));

        // Build a large level 2 file.
        writeRowsWithoutCompaction(writeOnlyTable, 0, 0, 1000);
        compactPartition(table, 1, true);

        List<DataFileMeta> files = currentDataFiles(table);
        assertThat(files).singleElement().satisfies(file -> assertThat(file.level()).isEqualTo(2));

        // Build a slightly smaller level 1 file without including level 2.
        writeRowsWithoutCompaction(writeOnlyTable, 2, 1000, 900);
        compactPartition(table, 3, false);

        files = currentDataFiles(table);
        assertThat(files).extracting(DataFileMeta::level).containsExactlyInAnyOrder(1, 2);

        // Add a small level 0 file. Level 0 alone cannot pick level 1, but level 0 and level 1
        // together are large enough to pick level 2.
        writeRowsWithoutCompaction(writeOnlyTable, 4, 1900, 200);

        files = currentDataFiles(table);
        assertThat(files).extracting(DataFileMeta::level).containsExactlyInAnyOrder(0, 1, 2);
        Map<Integer, Long> fileSizeByLevel =
                files.stream()
                        .collect(Collectors.toMap(DataFileMeta::level, DataFileMeta::fileSize));
        long level0Size = fileSizeByLevel.get(0);
        long level1Size = fileSizeByLevel.get(1);
        long level2Size = fileSizeByLevel.get(2);
        assertThat(level0Size * 101).isLessThan(level1Size * 100);
        assertThat((level0Size + level1Size) * 101).isGreaterThanOrEqualTo(level2Size * 100);

        compactPartition(table, 5, false);

        files = currentDataFiles(table);
        assertThat(files)
                .singleElement()
                .satisfies(
                        file -> {
                            assertThat(file.level()).isEqualTo(2);
                            assertThat(file.rowCount()).isEqualTo(2100);
                        });
    }

    private void writeRowsWithoutCompaction(
            FileStoreTable table, long commitIdentifier, int start, int count) throws Exception {
        try (StreamTableWrite write = table.newWrite(commitUser);
                StreamTableCommit commit = table.newCommit(commitUser)) {
            for (int i = start; i < start + count; i++) {
                write.write(rowData(1, i, (long) i));
            }
            commit.commit(commitIdentifier, write.prepareCommit(true, commitIdentifier));
        }
    }

    private void compactPartition(
            FileStoreTable table, long commitIdentifier, boolean fullCompaction) throws Exception {
        try (StreamTableWrite write = table.newWrite(commitUser);
                StreamTableCommit commit = table.newCommit(commitUser)) {
            write.compact(binaryRow(1), 0, fullCompaction);
            commit.commit(commitIdentifier, write.prepareCommit(true, commitIdentifier));
        }
    }

    private List<DataFileMeta> currentDataFiles(FileStoreTable table) throws Exception {
        return table.newSnapshotReader().read().dataSplits().stream()
                .flatMap(split -> split.dataFiles().stream())
                .collect(Collectors.toList());
    }

    @Test
    public void testStreamingReadOptimizedTable() throws Exception {
        FileStoreTable table =
                createFileStoreTable(options -> options.set(TARGET_FILE_SIZE, new MemorySize(1)));
        StreamTableWrite write = table.newWrite(commitUser);
        StreamTableCommit commit = table.newCommit(commitUser);

        write.write(rowDataWithKind(RowKind.INSERT, 1, 10, 100L));
        write.compact(binaryRow(1), 0, true);
        commit.commit(0, write.prepareCommit(true, 0));

        ReadOptimizedTable roTable = new ReadOptimizedTable(table);
        Function<InternalRow, String> rowDataToString =
                row ->
                        internalRowToString(
                                row,
                                DataTypes.ROW(
                                        DataTypes.INT(), DataTypes.INT(), DataTypes.BIGINT()));

        TableRead read = roTable.newRead();
        List<String> result = getResult(read, roTable.newScan().plan().splits(), rowDataToString);
        assertThat(result).containsExactlyInAnyOrder("+I[1, 10, 100]");

        assertThatThrownBy(roTable::newStreamScan)
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessage("Unsupported streaming scan for read optimized table");
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testReadDeletionVectorTable(boolean statsDenseStore) throws Exception {
        Consumer<Options> optionsSetter =
                options -> {
                    // let level has many files
                    options.set(TARGET_FILE_SIZE, new MemorySize(1));
                    options.set(DELETION_VECTORS_ENABLED, true);

                    if (statsDenseStore) {
                        options.set(CoreOptions.METADATA_STATS_MODE, "none");
                        options.set("fields.b.stats-mode", "full");
                    }
                };

        FileStoreTable table = createFileStoreTable(optionsSetter);
        StreamTableWrite write = table.newWrite(commitUser);
        IOManager ioManager = IOManager.create(tempDir.toString());
        write.withIOManager(ioManager);
        StreamTableCommit commit = table.newCommit(commitUser);

        write.write(rowDataWithKind(RowKind.INSERT, 1, 10, 100L));
        write.write(rowDataWithKind(RowKind.INSERT, 2, 20, 100L));
        commit.commit(0, write.prepareCommit(true, 0));
        write.write(rowDataWithKind(RowKind.INSERT, 1, 20, 200L));
        commit.commit(1, write.prepareCommit(true, 1));
        write.write(rowDataWithKind(RowKind.INSERT, 1, 10, 110L));
        commit.commit(2, write.prepareCommit(true, 2));

        // test result
        Function<InternalRow, String> rowDataToString =
                row ->
                        internalRowToString(
                                row,
                                DataTypes.ROW(
                                        DataTypes.INT(), DataTypes.INT(), DataTypes.BIGINT()));
        List<String> result =
                getResult(table.newRead(), table.newScan().plan().splits(), rowDataToString);
        assertThat(result)
                .containsExactlyInAnyOrder("+I[1, 10, 110]", "+I[1, 20, 200]", "+I[2, 20, 100]");

        // file layout
        // pt 1
        // level 4 (1, 10, 110L)
        // level 5 (1, 10, 100L), (1, 20, 200L)
        // pt 2
        // level 5 (2, 20, 100L)

        // test filter on dv table
        // with key filter pt = 1
        PredicateBuilder builder = new PredicateBuilder(ROW_TYPE);
        Predicate filter = builder.equal(0, 1);
        int files =
                table.newScan().withFilter(filter).plan().splits().stream()
                        .mapToInt(split -> ((DataSplit) split).dataFiles().size())
                        .sum();
        assertThat(files).isEqualTo(3);

        // with key filter pt = 1 and value filter idx2 = 110L
        filter = and(filter, builder.equal(2, 110L));
        files =
                table.newScan().withFilter(filter).plan().splits().stream()
                        .mapToInt(split -> ((DataSplit) split).dataFiles().size())
                        .sum();
        assertThat(files).isEqualTo(1);

        write.close();
        commit.close();
    }

    @Test
    public void testReadWithRawConvertibleSplits() throws Exception {
        FileStoreTable table =
                createFileStoreTable(
                        options -> {
                            options.set(FILE_FORMAT, CoreOptions.FILE_FORMAT_AVRO);
                            options.set(SOURCE_SPLIT_OPEN_FILE_COST, MemorySize.ofBytes(1));
                            options.set(SOURCE_SPLIT_TARGET_SIZE, MemorySize.ofKibiBytes(5));
                        });
        StreamTableWrite write = table.newWrite(commitUser);
        StreamTableCommit commit = table.newCommit(commitUser);

        // file1
        write.write(rowDataWithKind(RowKind.INSERT, 1, 0, 0L));
        commit.commit(0, write.prepareCommit(true, 0));

        // file2
        for (int i = 1; i < 1000; i++) {
            write.write(rowDataWithKind(RowKind.INSERT, 1, i, (long) i));
        }
        commit.commit(1, write.prepareCommit(true, 1));

        // file3
        write.write(rowDataWithKind(RowKind.INSERT, 1, 1000, 1000L));
        commit.commit(2, write.prepareCommit(true, 2));

        // file4
        write.write(rowDataWithKind(RowKind.INSERT, 1, 1000, 1001L));
        commit.commit(3, write.prepareCommit(true, 3));

        // split1[file1], split2[file2], split3[file3, file4]
        List<DataSplit> dataSplits = table.newSnapshotReader().read().dataSplits();
        assertThat(dataSplits).hasSize(3);
        assertThat(dataSplits.get(0).dataFiles()).hasSize(1);
        assertThat(dataSplits.get(0).convertToRawFiles()).isPresent();
        assertThat(dataSplits.get(1).dataFiles()).hasSize(1);
        assertThat(dataSplits.get(1).convertToRawFiles()).isPresent();
        assertThat(dataSplits.get(2).dataFiles()).hasSize(2);
        assertThat(dataSplits.get(2).convertToRawFiles()).isEmpty();

        Function<InternalRow, String> rowDataToString =
                row ->
                        internalRowToString(
                                row,
                                DataTypes.ROW(
                                        DataTypes.INT(), DataTypes.INT(), DataTypes.BIGINT()));
        List<String> result =
                getResult(table.newRead(), table.newScan().plan().splits(), rowDataToString);
        assertThat(result.size()).isEqualTo(1001);
        for (int i = 0; i < 1000; i++) {
            assertThat(result.get(i)).isEqualTo(String.format("+I[1, %s, %s]", i, i));
        }
        assertThat(result.get(1000)).isEqualTo("+I[1, 1000, 1001]");

        // compact all files
        write.compact(binaryRow(1), 0, true);
        commit.commit(4, write.prepareCommit(true, 4));

        // split1[compactedFile]
        dataSplits = table.newSnapshotReader().read().dataSplits();
        assertThat(dataSplits).hasSize(1);
        assertThat(dataSplits.get(0).dataFiles()).hasSize(1);
        assertThat(dataSplits.get(0).convertToRawFiles()).isPresent();

        result = getResult(table.newRead(), table.newScan().plan().splits(), rowDataToString);
        assertThat(result.size()).isEqualTo(1001);
        for (int i = 0; i < 1000; i++) {
            assertThat(result.get(i)).isEqualTo(String.format("+I[1, %s, %s]", i, i));
        }
        assertThat(result.get(1000)).isEqualTo("+I[1, 1000, 1001]");

        write.close();
        commit.close();
    }

    @Test
    public void testTableQueryForLookup() throws Exception {
        FileStoreTable table =
                createFileStoreTable(options -> options.set(CHANGELOG_PRODUCER, LOOKUP));
        innerTestTableQuery(table);
    }

    @Test
    public void testTableQueryForLookupLocalSortFile() throws Exception {
        FileStoreTable table =
                createFileStoreTable(options -> options.set(CHANGELOG_PRODUCER, LOOKUP));
        innerTestTableQuery(table);
    }

    @Test
    public void testTableQueryForNormal() throws Exception {
        FileStoreTable table = createFileStoreTable();
        innerTestTableQuery(table);
    }

    @Test
    public void testTableQueryDownloadsRemoteLookupFile() throws Exception {
        // Writer persists remote lookup ssts (deletion-vectors off -> "value" processor).
        FileStoreTable table =
                createFileStoreTable(
                        options -> {
                            options.set(CHANGELOG_PRODUCER, LOOKUP);
                            options.set(CoreOptions.LOOKUP_REMOTE_FILE_ENABLED, true);
                        });
        IOManager ioManager = IOManager.create(tempDir.toString());
        StreamTableWrite write = table.newWrite(commitUser).withIOManager(ioManager);
        StreamTableCommit commit = table.newCommit(commitUser);

        write.write(rowData(1, 10, 100L));
        write.write(rowData(1, 20, 200L));
        commit.commit(0, write.prepareCommit(true, 0));

        // overwrite key 10 then fully compact so all data lands in a single high-level file that
        // carries a remote lookup sst
        write.write(rowData(1, 10, 110L));
        write.compact(binaryRow(1), 0, true);
        commit.commit(1, write.prepareCommit(true, 1));
        write.close();
        commit.close();

        List<DataSplit> dataSplits = table.newSnapshotReader().read().dataSplits();
        List<DataFileMeta> dataFiles = new ArrayList<>();
        for (DataSplit split : dataSplits) {
            dataFiles.addAll(split.dataFiles());
        }
        // every remaining data file must carry a remote lookup sst, otherwise deleting the data
        // files below would make a lookup unanswerable regardless of the downloader
        assertThat(dataFiles).isNotEmpty();
        assertThat(dataFiles)
                .allMatch(
                        f -> f.extraFiles().stream().anyMatch(e -> e.endsWith(".value.v1.lookup")));

        // back up then delete the underlying data files: now a lookup can only be answered by
        // downloading the remote sst the writer persisted; a local rebuild (scan of the data file)
        // would fail. The backups let us restore the data files later to exercise the rebuild path.
        LocalFileIO fileIO = LocalFileIO.create();
        Map<Path, Path> dataFileBackups = new HashMap<>();
        for (DataSplit split : dataSplits) {
            for (DataFileMeta f : split.dataFiles()) {
                Path dataFilePath =
                        table.store()
                                .pathFactory()
                                .createDataFilePathFactory(split.partition(), split.bucket())
                                .toPath(f);
                Path backupPath = new Path(dataFilePath.getParent(), f.fileName() + ".bak");
                fileIO.copyFile(dataFilePath, backupPath, false);
                dataFileBackups.put(dataFilePath, backupPath);
                fileIO.deleteQuietly(dataFilePath);
            }
        }

        // full value (no projection) -> downloader is wired -> lookup succeeds via download
        PartialLookupMetrics metrics =
                new PartialLookupMetrics(new TestMetricRegistry(), table.identifier());
        LocalTableQuery query =
                table.newLocalTableQuery().withIOManager(ioManager).withMetrics(metrics);
        for (DataSplit split : dataSplits) {
            query.refreshFiles(
                    split.partition(),
                    split.bucket(),
                    Collections.emptyList(),
                    split.dataFiles(),
                    split.snapshotId());
        }
        InternalRow value = query.lookup(row(1), 0, row(10));
        assertThat(value).isNotNull();
        assertThat(BATCH_ROW_TO_STRING.apply(value))
                .isEqualTo("1|10|110|binary|varbinary|mapKey:mapVal|multiset");
        value = query.lookup(row(1), 0, row(20));
        assertThat(value).isNotNull();
        assertThat(BATCH_ROW_TO_STRING.apply(value))
                .isEqualTo("1|20|200|binary|varbinary|mapKey:mapVal|multiset");
        assertThat(metrics.lookupCount()).isEqualTo(2);
        assertThat(metrics.remoteAccessCount()).isEqualTo(1);
        query.close();

        // value projection -> remote sst (full value) is unsafe to reuse, so the downloader is
        // NOT wired and the read path falls back to rebuilding from the (now deleted) data file
        LocalTableQuery projected =
                table.newLocalTableQuery()
                        .withValueProjection(new int[] {2, 1, 0})
                        .withIOManager(ioManager);
        for (DataSplit split : dataSplits) {
            projected.refreshFiles(
                    split.partition(),
                    split.bucket(),
                    Collections.emptyList(),
                    split.dataFiles(),
                    split.snapshotId());
        }
        assertThatThrownBy(() -> projected.lookup(row(1), 0, row(10)))
                .isInstanceOf(Exception.class);
        projected.close();

        // restore the data files and confirm the same projected query (downloader still not wired)
        // now answers the lookup by rebuilding the sst locally from the data file
        for (Map.Entry<Path, Path> backup : dataFileBackups.entrySet()) {
            fileIO.copyFile(backup.getValue(), backup.getKey(), false);
        }
        LocalTableQuery rebuilt =
                table.newLocalTableQuery()
                        .withValueProjection(new int[] {2, 1, 0})
                        .withIOManager(ioManager);
        for (DataSplit split : dataSplits) {
            rebuilt.refreshFiles(
                    split.partition(),
                    split.bucket(),
                    Collections.emptyList(),
                    split.dataFiles(),
                    split.snapshotId());
        }
        InternalRow projectedValue = rebuilt.lookup(row(1), 0, row(10));
        assertThat(projectedValue).isNotNull();
        Function<InternalRow, String> projectToString =
                r -> r.getLong(0) + "|" + r.getInt(1) + "|" + r.getInt(2);
        assertThat(projectToString.apply(projectedValue)).isEqualTo("110|10|1");
        rebuilt.close();
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testLookupWithDropDelete(boolean specificConfig) throws Exception {
        FileStoreTable table =
                createFileStoreTable(
                        conf -> {
                            conf.set(CHANGELOG_PRODUCER, LOOKUP);
                            conf.set("num-levels", "2");
                            if (specificConfig) {
                                conf.set(FILE_FORMAT, "parquet");
                                conf.set(METADATA_STATS_MODE, "full");
                                conf.set(CHANGELOG_FILE_FORMAT, "avro");
                                conf.set(CHANGELOG_FILE_STATS_MODE, "none");
                            }
                        });
        IOManager ioManager = IOManager.create(tempDir.toString());
        StreamTableWrite write = table.newWrite(commitUser).withIOManager(ioManager);
        StreamTableCommit commit = table.newCommit(commitUser);
        write.write(rowData(1, 1, 100L));
        write.write(rowData(1, 2, 200L));
        commit.commit(0, write.prepareCommit(true, 0));

        // set num-levels = 2 to make sure that this delete can trigger compaction with drop delete
        write.write(rowDataWithKind(RowKind.DELETE, 1, 1, 100L));
        commit.commit(1, write.prepareCommit(true, 0));
        write.close();
        commit.close();

        Snapshot latestSnapshot = table.newSnapshotReader().snapshotManager().latestSnapshot();
        assertThat(latestSnapshot.commitKind()).isEqualTo(COMPACT);
        assertThat(latestSnapshot.totalRecordCount()).isEqualTo(1);

        assertThat(
                        getResult(
                                table.newRead(),
                                toSplits(table.newSnapshotReader().read().dataSplits()),
                                binaryRow(1),
                                0,
                                BATCH_ROW_TO_STRING))
                .isEqualTo(
                        Collections.singletonList(
                                "1|2|200|binary|varbinary|mapKey:mapVal|multiset"));

        if (specificConfig) {
            ManifestFileMeta manifest =
                    table.manifestListReader().read(latestSnapshot.changelogManifestList()).get(0);
            DataFileMeta file = table.manifestFileReader().read(manifest.fileName()).get(0).file();
            assertThat(file.fileName()).endsWith(".avro");
            assertThat(file.valueStats().minValues().getFieldCount()).isEqualTo(0);
        }
    }

    @ParameterizedTest(name = "changelog-producer = {0}")
    @ValueSource(strings = {"none", "input"})
    public void testRollbackToTagWithChangelogDecoupled(String changelogProducer) throws Exception {
        int commitTimes = ThreadLocalRandom.current().nextInt(100) + 6;
        FileStoreTable table =
                createFileStoreTable(
                        options ->
                                options.setString(
                                        CoreOptions.CHANGELOG_PRODUCER.key(), changelogProducer));
        table = prepareRollbackTable(commitTimes, table);

        int t1 = 1;
        int t2 = commitTimes - 3;
        int t3 = commitTimes - 1;
        table.createTag("test1", t1);
        table.createTag("test2", t2);
        table.createTag("test3", t3);

        // expire snapshots
        Options options = new Options();
        options.set(SNAPSHOT_EXPIRE_LIMIT, Integer.MAX_VALUE);
        // -------------changelog--------- |-------snapshot------|
        // s(1)test1 -------- s(c - 3)test2 --- s(c - 1) test3
        options.set(CoreOptions.SNAPSHOT_NUM_RETAINED_MIN, 2);
        options.set(CoreOptions.SNAPSHOT_NUM_RETAINED_MAX, 2);
        options.set(SNAPSHOT_EXPIRE_LIMIT, Integer.MAX_VALUE);
        options.set(CHANGELOG_NUM_RETAINED_MIN, 5);
        options.set(CHANGELOG_NUM_RETAINED_MAX, 5);
        table.copy(options.toMap()).newCommit("").expireSnapshots();

        table.rollbackTo("test3");
        assertReadChangelog(t3, table);

        table.rollbackTo("test2");
        assertReadChangelog(t2, table);

        table.rollbackTo("test1");

        assertRollbackTo(table, singletonList(1L), 1, 1, singletonList("test1"));
        ChangelogManager changelogManager = table.changelogManager();
        assertThat(changelogManager.earliestLongLivedChangelogId()).isNull();
        assertThat(changelogManager.latestLongLivedChangelogId()).isNull();
    }

    @ParameterizedTest
    @EnumSource(CoreOptions.MergeEngine.class)
    public void testForceLookupCompaction(CoreOptions.MergeEngine mergeEngine) throws Exception {
        Map<MergeEngine, Pair<Long, Long>> testData = new HashMap<>();
        testData.put(DEDUPLICATE, Pair.of(50L, 100L));
        testData.put(PARTIAL_UPDATE, Pair.of(null, 100L));
        testData.put(AGGREGATE, Pair.of(30L, 70L));
        testData.put(FIRST_ROW, Pair.of(100L, 70L));
        testData.put(MergeEngine.SPARSE_UPDATE, Pair.of(50L, 100L));

        Pair<Long, Long> currentTestData = testData.get(mergeEngine);
        FileStoreTable table =
                createFileStoreTable(
                        options -> {
                            options.set(CoreOptions.FORCE_LOOKUP, true);
                            options.set(MERGE_ENGINE, mergeEngine);
                            if (mergeEngine == AGGREGATE) {
                                options.set("fields.b.aggregate-function", "sum");
                            }
                        });
        StreamTableWrite write = table.newWrite(commitUser);
        StreamTableCommit commit = table.newCommit(commitUser);
        write.withIOManager(IOManager.create(tempDir.toString()));

        // write data
        write.write(rowData(1, 10, currentTestData.getLeft()));
        commit.commit(1, write.prepareCommit(true, 1));
        assertThat(table.snapshotManager().snapshotCount()).isEqualTo(2L);

        write.write(rowData(1, 10, currentTestData.getRight()));
        commit.commit(0, write.prepareCommit(true, 0));
        write.close();
        commit.close();
        assertThat(table.snapshotManager().snapshotCount()).isEqualTo(4L);
        assertThat(table.snapshotManager().latestSnapshot())
                .matches(snapshot -> snapshot.commitKind() == COMPACT);

        // 3 data files + bucket-0 directory
        List<java.nio.file.Path> files =
                Files.walk(new File(tablePath.toUri().getPath(), "pt=1/bucket-0").toPath())
                        .collect(Collectors.toList());
        assertThat(files.size()).isEqualTo(4);

        // 2 data files compact into 1 file
        FileStoreScan scan = table.store().newScan().withKind(ScanMode.DELTA);
        assertThat(scan.plan().files(FileKind.ADD).size()).isEqualTo(1);
        assertThat(scan.plan().files(FileKind.DELETE).size()).isEqualTo(2);

        // check result
        List<Split> splits = toSplits(table.newSnapshotReader().read().dataSplits());
        TableRead read = table.newRead();
        assertThat(getResult(read, splits, binaryRow(1), 0, BATCH_ROW_TO_STRING))
                .isEqualTo(
                        Collections.singletonList(
                                "1|10|100|binary|varbinary|mapKey:mapVal|multiset"));
    }

    @Test
    public void testEqualsAndHashCode() throws Exception {
        // Test same table equals and hashCode consistency
        FileStoreTable table1 = createFileStoreTable();
        FileStoreTable table2 = table1.copy(table1.schema());
        assertThat(table1.equals(table2)).isTrue();
        assertThat(table1.hashCode()).isEqualTo(table2.hashCode());

        // Test with different options
        Map<String, String> optionsWithMock = new HashMap<>(table1.schema().options());
        optionsWithMock.put("mockKey", "mockValue");
        TableSchema schemaWithMock = table1.schema().copy(optionsWithMock);
        FileStoreTable tableWithMock = table1.copy(schemaWithMock);

        assertThat(table1.equals(tableWithMock)).isFalse();
        assertThat(table1.hashCode()).isNotEqualTo(tableWithMock.hashCode());

        // Test same options should be equal
        Map<String, String> sameOptionsWithMock = new HashMap<>(table1.schema().options());
        sameOptionsWithMock.put("mockKey", "mockValue");
        TableSchema sameSchemaWithMock = table1.schema().copy(sameOptionsWithMock);
        FileStoreTable sameTableWithMock = table1.copy(sameSchemaWithMock);

        assertThat(tableWithMock.equals(sameTableWithMock)).isTrue();
        assertThat(tableWithMock.hashCode()).isEqualTo(sameTableWithMock.hashCode());
    }

    private void assertReadChangelog(int id, FileStoreTable table) throws Exception {
        // read the changelog at #{id}
        table = table.copy(singletonMap(CoreOptions.SCAN_SNAPSHOT_ID.key(), String.valueOf(id)));
        ReadBuilder readBuilder = table.newReadBuilder();
        StreamTableScan scan = readBuilder.newStreamScan();

        // skip the NextSnapshot
        scan.plan();
        List<String> results =
                getResult(readBuilder.newRead(), scan.plan().splits(), BATCH_ROW_TO_STRING);
        if (id == 1) {
            assertThat(results).isEmpty();
        } else {
            assertThat(results)
                    .containsExactlyInAnyOrder(
                            String.format(
                                    "%s|%s|%s|binary|varbinary|mapKey:mapVal|multiset",
                                    id - 1, (id - 1) * 10, (id - 1) * 100));
        }
    }

    private void innerTestTableQuery(FileStoreTable table) throws Exception {
        IOManager ioManager = IOManager.create(tempDir.toString());
        StreamTableWrite write = table.newWrite(commitUser).withIOManager(ioManager);
        StreamTableCommit commit = table.newCommit(commitUser);

        // first write

        write.write(rowData(1, 10, 100L));
        List<CommitMessage> commitMessages1 = write.prepareCommit(true, 0);
        commit.commit(0, commitMessages1);

        LocalTableQuery query = table.newLocalTableQuery();
        query.withIOManager(ioManager);

        refreshTableService(query, commitMessages1, table.snapshotManager().latestSnapshot().id());
        InternalRow value = query.lookup(row(1), 0, row(10));
        assertThat(value).isNotNull();
        assertThat(BATCH_ROW_TO_STRING.apply(value))
                .isEqualTo("1|10|100|binary|varbinary|mapKey:mapVal|multiset");

        // second write

        write.write(rowData(1, 10, 200L));
        write.write(rowData(3, 10, 300L));
        List<CommitMessage> commitMessages2 = write.prepareCommit(true, 0);
        commit.commit(0, commitMessages2);

        refreshTableService(query, commitMessages2, table.snapshotManager().latestSnapshot().id());

        value = query.lookup(row(1), 0, row(10));
        assertThat(value).isNotNull();
        assertThat(BATCH_ROW_TO_STRING.apply(value))
                .isEqualTo("1|10|200|binary|varbinary|mapKey:mapVal|multiset");

        value = query.lookup(row(3), 0, row(10));
        assertThat(value).isNotNull();
        assertThat(BATCH_ROW_TO_STRING.apply(value))
                .isEqualTo("3|10|300|binary|varbinary|mapKey:mapVal|multiset");

        // query non value

        value = query.lookup(row(1), 0, row(20));
        assertThat(value).isNull();

        // projection

        query.close();
        query.withValueProjection(new int[] {2, 1, 0});
        refreshTableService(query, commitMessages1, table.snapshotManager().latestSnapshot().id());
        refreshTableService(query, commitMessages2, table.snapshotManager().latestSnapshot().id());
        value = query.lookup(row(1), 0, row(10));
        assertThat(value).isNotNull();
        Function<InternalRow, String> projectToString =
                rowData -> rowData.getLong(0) + "|" + rowData.getInt(1) + "|" + rowData.getInt(2);
        assertThat(projectToString.apply(value)).isEqualTo("200|10|1");

        query.close();
        write.close();
        commit.close();
    }

    private void refreshTableService(
            LocalTableQuery query, List<CommitMessage> commitMessages, long snapshotId) {
        for (CommitMessage m : commitMessages) {
            CommitMessageImpl msg = (CommitMessageImpl) m;
            query.refreshFiles(
                    msg.partition(),
                    msg.bucket(),
                    Collections.emptyList(),
                    msg.newFilesIncrement().newFiles(),
                    snapshotId);
            query.refreshFiles(
                    msg.partition(),
                    msg.bucket(),
                    msg.compactIncrement().compactBefore(),
                    msg.compactIncrement().compactAfter(),
                    snapshotId);
        }
    }

    @Test
    public void writeMultiplePartitions() throws Exception {
        testWritePreemptMemory(false);
    }

    @Test
    public void writeSinglePartition() throws Exception {
        testWritePreemptMemory(true);
    }

    @Test
    public void testSwitchBranch() throws Exception {
        String branchName = "fallback";
        FileStoreTable mainTable =
                createFileStoreTable(options -> options.set(BUCKET, BucketMode.POSTPONE_BUCKET));
        mainTable.createBranch(branchName);
        FileStoreTable branchTable = mainTable.switchToBranch(branchName);
        assertThat(branchTable.catalogEnvironment().identifier().getBranchName())
                .isEqualTo(branchName);
    }

    private void testWritePreemptMemory(boolean singlePartition) throws Exception {
        // write
        FileStoreTable table =
                createFileStoreTable(
                        options -> {
                            // Run with minimal memory to ensure a more intense preempt
                            // Currently a writer needs at least one page
                            int pages = 10;
                            options.set(
                                    CoreOptions.WRITE_BUFFER_SIZE, new MemorySize(pages * 1024));
                            options.set(CoreOptions.PAGE_SIZE, new MemorySize(1024));
                        });
        StreamTableWrite write = table.newWrite(commitUser);
        StreamTableCommit commit = table.newCommit(commitUser);
        Random random = new Random();
        List<String> expected = new ArrayList<>();
        for (int i = 0; i < 10_000; i++) {
            GenericRow row = rowData(singlePartition ? 0 : random.nextInt(5), i, i * 10L);
            write.write(row);
            expected.add(BATCH_ROW_TO_STRING.apply(row));
        }
        commit.commit(0, write.prepareCommit(true, 0));
        write.close();
        commit.close();

        // read
        List<Split> splits = toSplits(table.newSnapshotReader().read().dataSplits());
        TableRead read = table.newRead();
        List<String> results = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            results.addAll(getResult(read, splits, binaryRow(i), 0, BATCH_ROW_TO_STRING));
        }
        assertThat(results).containsExactlyInAnyOrder(expected.toArray(new String[0]));
    }

    @Override
    protected FileStoreTable createFileStoreTable(Consumer<Options> configure, RowType rowType)
            throws Exception {
        Options options = new Options();
        options.set(CoreOptions.PATH, tablePath.toString());
        options.set(BUCKET, 1);
        configure.accept(options);
        TableSchema tableSchema =
                SchemaUtils.forceCommit(
                        new FileSystemSchemaManager(LocalFileIO.create(), tablePath),
                        new Schema(
                                rowType.getFields(),
                                Collections.singletonList("pt"),
                                Arrays.asList("pt", "a"),
                                options.toMap(),
                                ""));
        return new PrimaryKeyFileStoreTable(FileIOFinder.find(tablePath), tablePath, tableSchema);
    }

    @Test
    public void testMergeBranchPrimaryKeyTable() throws Exception {
        FileStoreTable table = createFileStoreTable();

        try (StreamTableWrite write = table.newWrite(commitUser);
                StreamTableCommit commit = table.newCommit(commitUser)) {
            write.write(rowData(0, 0, 0L));
            commit.commit(0, write.prepareCommit(false, 1));
        }

        table.createTag("tag1", 1);
        table.createBranch(BRANCH_NAME, "tag1");

        assertThatThrownBy(() -> table.mergeBranch(BRANCH_NAME, "main"))
                .satisfies(anyCauseMatches(IllegalArgumentException.class, "append-only tables"));
    }

    @Test
    public void testSnapshotSequenceOrdering() throws Exception {
        FileStoreTable table =
                createFileStoreTable(
                        conf -> {
                            conf.set(CoreOptions.SEQUENCE_SNAPSHOT_ORDERING, true);
                            conf.set(CoreOptions.WRITE_ONLY, true);
                        });
        StreamTableWrite write = table.newWrite(commitUser);
        StreamTableCommit commit = table.newCommit(commitUser);

        // Snapshot 1: write pk=(1,10) many times so that the per-record sequence number is high.
        for (int i = 0; i < 100; i++) {
            write.write(rowData(1, 10, 999L));
        }
        commit.commit(0, write.prepareCommit(false, 0));

        // Snapshot 2: write pk=(1,10) once with a lower value. Because the snapshot id (2)
        // is larger than snapshot 1, this record should win even though its per-record sequence
        // number is much lower.
        write.write(rowData(1, 10, 1L));
        commit.commit(1, write.prepareCommit(false, 1));

        List<Split> splits = toSplits(table.newSnapshotReader().read().dataSplits());
        TableRead read = table.newReadBuilder().newRead();
        Function<InternalRow, String> toString =
                r -> r.getInt(0) + "|" + r.getInt(1) + "|" + r.getLong(2);
        List<String> result = getResult(read, splits, toString);
        assertThat(result).containsExactly("1|10|1");

        write.close();
        commit.close();
    }

    @Test
    public void testSnapshotSequenceOrderingWithMinHeap() throws Exception {
        FileStoreTable table =
                createFileStoreTable(
                        conf -> {
                            conf.set(CoreOptions.SEQUENCE_SNAPSHOT_ORDERING, true);
                            conf.set(CoreOptions.WRITE_ONLY, true);
                            conf.set(CoreOptions.SORT_ENGINE, CoreOptions.SortEngine.MIN_HEAP);
                        });
        StreamTableWrite write = table.newWrite(commitUser);
        StreamTableCommit commit = table.newCommit(commitUser);

        for (int i = 0; i < 100; i++) {
            write.write(rowData(1, 10, 999L));
        }
        commit.commit(0, write.prepareCommit(false, 0));

        write.write(rowData(1, 10, 1L));
        commit.commit(1, write.prepareCommit(false, 1));

        List<Split> splits = toSplits(table.newSnapshotReader().read().dataSplits());
        TableRead read = table.newReadBuilder().newRead();
        Function<InternalRow, String> toString =
                r -> r.getInt(0) + "|" + r.getInt(1) + "|" + r.getLong(2);
        List<String> result = getResult(read, splits, toString);
        assertThat(result).containsExactly("1|10|1");

        write.close();
        commit.close();
    }

    @Test
    public void testSnapshotSequenceOrderingFallsBackToSequenceWithinSnapshot() throws Exception {
        FileStoreTable table =
                createFileStoreTable(
                        conf -> {
                            conf.set(CoreOptions.SEQUENCE_SNAPSHOT_ORDERING, true);
                            conf.set(CoreOptions.WRITE_ONLY, true);
                        });
        StreamTableWrite write = table.newWrite(commitUser);
        StreamTableCommit commit = table.newCommit(commitUser);

        // Within a single snapshot, sequence number is the tiebreaker. The later write (999)
        // gets a higher sequence number and should win.
        write.write(rowData(1, 10, 1L));
        write.write(rowData(1, 10, 999L));
        commit.commit(0, write.prepareCommit(false, 0));

        List<Split> splits = toSplits(table.newSnapshotReader().read().dataSplits());
        TableRead read = table.newReadBuilder().newRead();
        Function<InternalRow, String> toString =
                r -> r.getInt(0) + "|" + r.getInt(1) + "|" + r.getLong(2);
        List<String> result = getResult(read, splits, toString);
        assertThat(result).containsExactly("1|10|999");

        write.close();
        commit.close();
    }

    @Test
    public void testSnapshotSequenceOrderingCompactionPreservesInputSnapshotId() throws Exception {
        FileStoreTable table =
                createFileStoreTable(
                        conf -> {
                            conf.set(CoreOptions.SEQUENCE_SNAPSHOT_ORDERING, true);
                            conf.set(CoreOptions.WRITE_ONLY, true);
                        });
        StreamTableWrite write = table.newWrite(commitUser);
        StreamTableCommit commit = table.newCommit(commitUser);

        // Snapshot 1: write pk=(1,10) with val=100
        write.write(rowData(1, 10, 100L));
        commit.commit(0, write.prepareCommit(false, 0));

        // Snapshot 2: write pk=(1,10) with val=200 (this should win after compaction)
        write.write(rowData(1, 10, 200L));
        commit.commit(1, write.prepareCommit(false, 1));

        // Snapshot 3: write a DIFFERENT key pk=(1,20)
        write.write(rowData(1, 20, 300L));
        commit.commit(2, write.prepareCommit(false, 2));

        // Snapshot 4: compact using dedicated compact writer (simulates compact job)
        write.close();
        commit.close();
        FileStoreTable compactTable =
                table.copy(Collections.singletonMap(CoreOptions.WRITE_ONLY.key(), "false"));
        StreamTableWrite compactWrite = compactTable.newWrite(commitUser);
        StreamTableCommit compactCommit = compactTable.newCommit(commitUser);
        compactWrite.compact(binaryRow(1), 0, true);
        compactCommit.commit(3, compactWrite.prepareCommit(true, 3));
        compactWrite.close();
        compactCommit.close();

        List<DataSplit> splits = table.newSnapshotReader().read().dataSplits();
        for (DataSplit split : splits) {
            for (DataFileMeta file : split.dataFiles()) {
                // The compacted file's minSequenceNumber should reflect the min snapshot id
                // of records inside (from per-record _SEQUENCE_NUMBER values written during
                // compaction), NOT the compaction commit's snapshot id (4).
                assertThat(file.minSequenceNumber())
                        .as(
                                "Compacted file %s should have minSequenceNumber from per-record "
                                        + "snapshot ids, not the compaction commit's snapshot id",
                                file.fileName())
                        .isLessThanOrEqualTo(3);
            }
        }

        // Also verify the read result is correct
        TableRead read = table.newReadBuilder().newRead();
        Function<InternalRow, String> toString =
                r -> r.getInt(0) + "|" + r.getInt(1) + "|" + r.getLong(2);
        List<String> result = getResult(read, toSplits(splits), toString);
        assertThat(result).containsExactlyInAnyOrder("1|10|200", "1|20|300");
    }

    @Test
    public void testSnapshotSequenceOrderingCompactionNoOrderingReversal() throws Exception {
        // Reproduces the scenario from the PR review: compaction of files from
        // snapshot 1 and 3 must NOT cause records from snapshot 1 to win over
        // an uncompacted file from snapshot 2.
        FileStoreTable table =
                createFileStoreTable(
                        conf -> {
                            conf.set(CoreOptions.SEQUENCE_SNAPSHOT_ORDERING, true);
                            conf.set(CoreOptions.WRITE_ONLY, true);
                            conf.set(CoreOptions.BUCKET, 1);
                        });
        StreamTableWrite write = table.newWrite(commitUser);
        StreamTableCommit commit = table.newCommit(commitUser);

        // Snapshot 1: write pk=(1,10) with val=100
        write.write(rowData(1, 10, 100L));
        commit.commit(0, write.prepareCommit(false, 0));

        // Snapshot 2: write SAME key pk=(1,10) with val=200 — this should win
        write.write(rowData(1, 10, 200L));
        commit.commit(1, write.prepareCommit(false, 1));

        // Snapshot 3: write DIFFERENT key pk=(1,20) with val=300
        write.write(rowData(1, 20, 300L));
        commit.commit(2, write.prepareCommit(false, 2));

        // Compact all files using dedicated compact writer
        write.close();
        commit.close();
        FileStoreTable compactTable =
                table.copy(Collections.singletonMap(CoreOptions.WRITE_ONLY.key(), "false"));
        StreamTableWrite compactWrite = compactTable.newWrite(commitUser);
        StreamTableCommit compactCommit = compactTable.newCommit(commitUser);
        compactWrite.compact(binaryRow(1), 0, true);
        compactCommit.commit(3, compactWrite.prepareCommit(true, 3));
        compactWrite.close();
        compactCommit.close();

        // Write pk=(1,10) again with val=999 — snapshot 5 should definitely win
        write = table.newWrite(commitUser);
        commit = table.newCommit(commitUser);
        write.write(rowData(1, 10, 999L));
        commit.commit(4, write.prepareCommit(false, 4));

        write.close();
        commit.close();

        List<Split> splits = toSplits(table.newSnapshotReader().read().dataSplits());
        TableRead read = table.newReadBuilder().newRead();
        Function<InternalRow, String> toString =
                r -> r.getInt(0) + "|" + r.getInt(1) + "|" + r.getLong(2);
        List<String> result = getResult(read, splits, toString);
        // pk=(1,10): snapshot 5 (val=999) wins over snapshot 2 (val=200) and snapshot 1 (val=100)
        // pk=(1,20): snapshot 3 (val=300) is the only version
        assertThat(result).containsExactlyInAnyOrder("1|10|999", "1|20|300");
    }

    @Test
    public void testSnapshotSequenceOrderingMultiRoundCompaction() throws Exception {
        FileStoreTable table =
                createFileStoreTable(
                        conf -> {
                            conf.set(CoreOptions.SEQUENCE_SNAPSHOT_ORDERING, true);
                            conf.set(CoreOptions.WRITE_ONLY, true);
                            conf.set(CoreOptions.BUCKET, 1);
                        });
        StreamTableWrite write = table.newWrite(commitUser);
        StreamTableCommit commit = table.newCommit(commitUser);

        // Snapshot 1: pk=(1,10) val=100
        write.write(rowData(1, 10, 100L));
        commit.commit(0, write.prepareCommit(false, 0));

        // Snapshot 2: pk=(1,10) val=200 — should win over snapshot 1
        write.write(rowData(1, 10, 200L));
        commit.commit(1, write.prepareCommit(false, 1));

        // Snapshot 3: pk=(1,20) val=300
        write.write(rowData(1, 20, 300L));
        commit.commit(2, write.prepareCommit(false, 2));

        // First compaction (snapshot 4) using dedicated compact writer
        write.close();
        commit.close();
        FileStoreTable compactTable =
                table.copy(Collections.singletonMap(CoreOptions.WRITE_ONLY.key(), "false"));
        StreamTableWrite compactWrite = compactTable.newWrite(commitUser);
        StreamTableCommit compactCommit = compactTable.newCommit(commitUser);
        compactWrite.compact(binaryRow(1), 0, true);
        compactCommit.commit(3, compactWrite.prepareCommit(true, 3));
        compactWrite.close();
        compactCommit.close();

        // Snapshot 5: pk=(1,10) val=500 — should win over everything
        write = table.newWrite(commitUser);
        commit = table.newCommit(commitUser);
        write.write(rowData(1, 10, 500L));
        commit.commit(4, write.prepareCommit(false, 4));

        // Snapshot 6: pk=(1,30) val=600
        write.write(rowData(1, 30, 600L));
        commit.commit(5, write.prepareCommit(false, 5));

        // Second compaction (snapshot 7) using dedicated compact writer
        write.close();
        commit.close();
        compactWrite = compactTable.newWrite(commitUser);
        compactCommit = compactTable.newCommit(commitUser);
        compactWrite.compact(binaryRow(1), 0, true);
        compactCommit.commit(6, compactWrite.prepareCommit(true, 6));
        compactWrite.close();
        compactCommit.close();

        List<Split> splits = toSplits(table.newSnapshotReader().read().dataSplits());
        TableRead read = table.newReadBuilder().newRead();
        Function<InternalRow, String> toString =
                r -> r.getInt(0) + "|" + r.getInt(1) + "|" + r.getLong(2);
        List<String> result = getResult(read, splits, toString);
        assertThat(result).containsExactlyInAnyOrder("1|10|500", "1|20|300", "1|30|600");
    }

    @Test
    public void testSnapshotSequenceOrderingWithChangelogInput() throws Exception {
        FileStoreTable table =
                createFileStoreTable(
                        conf -> {
                            conf.set(CoreOptions.SEQUENCE_SNAPSHOT_ORDERING, true);
                            conf.set(CoreOptions.WRITE_ONLY, true);
                            conf.set(CHANGELOG_PRODUCER, ChangelogProducer.INPUT);
                        });
        StreamTableWrite write = table.newWrite(commitUser);
        StreamTableCommit commit = table.newCommit(commitUser);

        write.write(rowData(1, 10, 100L));
        commit.commit(0, write.prepareCommit(false, 0));

        write.write(rowData(1, 10, 1L));
        commit.commit(1, write.prepareCommit(false, 1));

        List<Split> splits = toSplits(table.newSnapshotReader().read().dataSplits());
        TableRead read = table.newReadBuilder().newRead();
        Function<InternalRow, String> toString =
                r -> r.getInt(0) + "|" + r.getInt(1) + "|" + r.getLong(2);
        List<String> result = getResult(read, splits, toString);
        assertThat(result).containsExactly("1|10|1");

        write.close();
        commit.close();
    }

    @Test
    public void testSnapshotSequenceOrderingWithChangelogLookup() throws Exception {
        FileStoreTable table =
                createFileStoreTable(
                        conf -> {
                            conf.set(CoreOptions.SEQUENCE_SNAPSHOT_ORDERING, true);
                            conf.set(CoreOptions.WRITE_ONLY, true);
                            conf.set(CHANGELOG_PRODUCER, LOOKUP);
                        });
        StreamTableWrite write =
                table.newWrite(commitUser).withIOManager(new IOManagerImpl(tempDir.toString()));
        StreamTableCommit commit = table.newCommit(commitUser);

        write.write(rowData(1, 10, 100L));
        commit.commit(0, write.prepareCommit(false, 0));

        write.write(rowData(1, 10, 1L));
        commit.commit(1, write.prepareCommit(false, 1));

        List<Split> splits = toSplits(table.newSnapshotReader().read().dataSplits());
        TableRead read = table.newReadBuilder().newRead();
        Function<InternalRow, String> toString =
                r -> r.getInt(0) + "|" + r.getInt(1) + "|" + r.getLong(2);
        List<String> result = getResult(read, splits, toString);
        assertThat(result).containsExactly("1|10|1");

        write.close();
        commit.close();
    }

    @Test
    public void testSnapshotSequenceOrderingDeleteFromLaterSnapshot() throws Exception {
        FileStoreTable table =
                createFileStoreTable(
                        conf -> {
                            conf.set(CoreOptions.SEQUENCE_SNAPSHOT_ORDERING, true);
                            conf.set(CoreOptions.WRITE_ONLY, true);
                        });
        StreamTableWrite write = table.newWrite(commitUser);
        StreamTableCommit commit = table.newCommit(commitUser);

        write.write(rowData(1, 10, 100L));
        commit.commit(0, write.prepareCommit(false, 0));

        write.write(rowDataWithKind(RowKind.DELETE, 1, 10, 100L));
        commit.commit(1, write.prepareCommit(false, 1));

        List<Split> splits = toSplits(table.newSnapshotReader().read().dataSplits());
        TableRead read = table.newReadBuilder().newRead();
        Function<InternalRow, String> toString =
                r -> r.getInt(0) + "|" + r.getInt(1) + "|" + r.getLong(2);
        List<String> result = getResult(read, splits, toString);
        assertThat(result).isEmpty();

        write.close();
        commit.close();
    }

    /**
     * Regression: with snapshot-ordering on, a partial-update merge function must keep its result's
     * {@code sequenceNumber} equal to the snapshot id carried by its inputs. The compacted file's
     * per-record {@code _SEQUENCE_NUMBER} (and therefore its file-level minSequenceNumber) must
     * stay a real snapshot id (>= 0); a regression to -1 would break ordering against later
     * snapshots.
     */
    @Test
    public void testSnapshotSequenceOrderingPartialUpdateCompactionPreservesSnapshotId()
            throws Exception {
        RowType rowType =
                RowType.of(
                        new DataType[] {
                            DataTypes.INT(), DataTypes.INT(), DataTypes.INT(), DataTypes.INT()
                        },
                        new String[] {"pt", "a", "b", "c"});
        FileStoreTable table =
                createFileStoreTable(
                        conf -> {
                            conf.set(CoreOptions.SEQUENCE_SNAPSHOT_ORDERING, true);
                            conf.set(CoreOptions.WRITE_ONLY, true);
                            conf.set(MERGE_ENGINE, PARTIAL_UPDATE);
                            conf.set(BUCKET, 1);
                        },
                        rowType);
        StreamTableWrite write = table.newWrite(commitUser);
        StreamTableCommit commit = table.newCommit(commitUser);

        // Snapshot 1: partial write of column b
        write.write(GenericRow.of(1, 1, 100, null));
        commit.commit(0, write.prepareCommit(false, 0));

        // Snapshot 2: partial write of column c — partial-update merges with snapshot 1's row
        write.write(GenericRow.of(1, 1, null, 200));
        commit.commit(1, write.prepareCommit(false, 1));

        // Snapshot 3: compact files from snapshots 1+2 using a dedicated compact writer. The
        // compaction reader merges the two partial rows through PartialUpdateMergeFunction; the
        // merged record's sequenceNumber must stay a real snapshot id.
        write.close();
        commit.close();
        FileStoreTable compactTable =
                table.copy(Collections.singletonMap(CoreOptions.WRITE_ONLY.key(), "false"));
        StreamTableWrite compactWrite = compactTable.newWrite(commitUser);
        StreamTableCommit compactCommit = compactTable.newCommit(commitUser);
        compactWrite.compact(binaryRow(1), 0, true);
        compactCommit.commit(2, compactWrite.prepareCommit(true, 2));
        compactWrite.close();
        compactCommit.close();

        List<DataSplit> splitsAfterCompact = table.newSnapshotReader().read().dataSplits();
        for (DataSplit split : splitsAfterCompact) {
            for (DataFileMeta file : split.dataFiles()) {
                assertThat(file.minSequenceNumber())
                        .as(
                                "Compacted file %s must carry a real snapshot id in"
                                        + " minSequenceNumber (>= 0). A value of -1 means the"
                                        + " partial-update merge result lost its snapshot id"
                                        + " during compaction.",
                                file.fileName())
                        .isGreaterThanOrEqualTo(0L);
            }
        }

        // Snapshot 4: write a fresh value of b — this snapshot must win.
        write = table.newWrite(commitUser);
        commit = table.newCommit(commitUser);
        write.write(GenericRow.of(1, 1, 999, null));
        commit.commit(3, write.prepareCommit(false, 3));

        // Snapshot 5: another compaction using dedicated compact writer
        write.close();
        commit.close();
        compactWrite = compactTable.newWrite(commitUser);
        compactCommit = compactTable.newCommit(commitUser);
        compactWrite.compact(binaryRow(1), 0, true);
        compactCommit.commit(4, compactWrite.prepareCommit(true, 4));
        compactWrite.close();
        compactCommit.close();
        for (DataSplit split : table.newSnapshotReader().read().dataSplits()) {
            for (DataFileMeta file : split.dataFiles()) {
                assertThat(file.minSequenceNumber())
                        .as("Final compacted file %s minSequenceNumber", file.fileName())
                        .isGreaterThanOrEqualTo(0L);
                assertThat(file.maxSequenceNumber())
                        .as("Final compacted file %s maxSequenceNumber", file.fileName())
                        .isGreaterThanOrEqualTo(0L);
            }
        }

        List<Split> splits = toSplits(table.newSnapshotReader().read().dataSplits());
        TableRead read = table.newReadBuilder().newRead();
        Function<InternalRow, String> toString =
                r ->
                        r.getInt(0)
                                + "|"
                                + r.getInt(1)
                                + "|"
                                + (r.isNullAt(2) ? "null" : r.getInt(2))
                                + "|"
                                + (r.isNullAt(3) ? "null" : r.getInt(3));
        List<String> result = getResult(read, splits, toString);
        // b=999 (snapshot 4 wins over snapshot 1's 100), c=200 (only snapshot 2 wrote it)
        assertThat(result).containsExactly("1|1|999|200");

        write.close();
        commit.close();
    }

    /**
     * Regression: with snapshot-ordering on, an aggregate merge function must keep its result's
     * {@code sequenceNumber} equal to the snapshot id carried by its inputs. Mirrors the
     * partial-update regression — if the merged record loses the snapshot id, the compacted file's
     * minSequenceNumber regresses to -1.
     */
    @Test
    public void testSnapshotSequenceOrderingAggregateCompactionPreservesSnapshotId()
            throws Exception {
        RowType rowType =
                RowType.of(
                        new DataType[] {
                            DataTypes.INT(), DataTypes.INT(), DataTypes.INT(), DataTypes.INT()
                        },
                        new String[] {"pt", "a", "b", "c"});
        FileStoreTable table =
                createFileStoreTable(
                        conf -> {
                            conf.set(CoreOptions.SEQUENCE_SNAPSHOT_ORDERING, true);
                            conf.set(CoreOptions.WRITE_ONLY, true);
                            conf.set(MERGE_ENGINE, AGGREGATE);
                            conf.set(BUCKET, 1);
                            conf.set("fields.b.aggregate-function", "sum");
                            conf.set("fields.c.aggregate-function", "max");
                        },
                        rowType);
        StreamTableWrite write = table.newWrite(commitUser);
        StreamTableCommit commit = table.newCommit(commitUser);

        // Snapshot 1
        write.write(GenericRow.of(1, 1, 10, 100));
        commit.commit(0, write.prepareCommit(false, 0));

        // Snapshot 2: aggregates with snapshot 1's row.
        write.write(GenericRow.of(1, 1, 20, 50));
        commit.commit(1, write.prepareCommit(false, 1));

        // Snapshot 3: compact using dedicated compact writer
        write.close();
        commit.close();
        FileStoreTable compactTable =
                table.copy(Collections.singletonMap(CoreOptions.WRITE_ONLY.key(), "false"));
        StreamTableWrite compactWrite = compactTable.newWrite(commitUser);
        StreamTableCommit compactCommit = compactTable.newCommit(commitUser);
        compactWrite.compact(binaryRow(1), 0, true);
        compactCommit.commit(2, compactWrite.prepareCommit(true, 2));
        compactWrite.close();
        compactCommit.close();

        for (DataSplit split : table.newSnapshotReader().read().dataSplits()) {
            for (DataFileMeta file : split.dataFiles()) {
                assertThat(file.minSequenceNumber())
                        .as(
                                "Aggregate-compacted file %s must carry a real snapshot id in"
                                        + " minSequenceNumber (>= 0). A value of -1 means the"
                                        + " aggregate merge result lost its snapshot id during"
                                        + " compaction.",
                                file.fileName())
                        .isGreaterThanOrEqualTo(0L);
            }
        }

        // Snapshot 4: another insert that must aggregate on top of the compacted result.
        write = table.newWrite(commitUser);
        commit = table.newCommit(commitUser);
        write.write(GenericRow.of(1, 1, 5, 999));
        commit.commit(3, write.prepareCommit(false, 3));

        // Snapshot 5: final compaction using dedicated compact writer
        write.close();
        commit.close();
        compactWrite = compactTable.newWrite(commitUser);
        compactCommit = compactTable.newCommit(commitUser);
        compactWrite.compact(binaryRow(1), 0, true);
        compactCommit.commit(4, compactWrite.prepareCommit(true, 4));
        compactWrite.close();
        compactCommit.close();
        for (DataSplit split : table.newSnapshotReader().read().dataSplits()) {
            for (DataFileMeta file : split.dataFiles()) {
                assertThat(file.minSequenceNumber())
                        .as("Final compacted file %s minSequenceNumber", file.fileName())
                        .isGreaterThanOrEqualTo(0L);
                assertThat(file.maxSequenceNumber())
                        .as("Final compacted file %s maxSequenceNumber", file.fileName())
                        .isGreaterThanOrEqualTo(0L);
            }
        }

        List<Split> splits = toSplits(table.newSnapshotReader().read().dataSplits());
        TableRead read = table.newReadBuilder().newRead();
        Function<InternalRow, String> toString =
                r -> r.getInt(0) + "|" + r.getInt(1) + "|" + r.getInt(2) + "|" + r.getInt(3);
        List<String> result = getResult(read, splits, toString);
        // b = sum(10, 20, 5) = 35, c = max(100, 50, 999) = 999
        assertThat(result).containsExactly("1|1|35|999");

        write.close();
        commit.close();
    }

    @Test
    public void testReadWithLimitOnEmptyPlan() throws Exception {
        FileStoreTable table = createFileStoreTable();
        TableScan.Plan plan = table.newScan().plan();
        assertThat(plan.splits()).isEmpty();

        RecordReader<InternalRow> reader =
                table.newRead().withLimit(10).createReader(plan.splits());
        AtomicInteger cnt = new AtomicInteger(0);
        reader.forEachRemaining(row -> cnt.incrementAndGet());
        assertThat(cnt.get()).isEqualTo(0);
        reader.close();
    }

    @Test
    public void testReadWithLimitThroughTableReadPath() throws Exception {
        FileStoreTable table = createFileStoreTable();
        StreamTableWrite write = table.newWrite(commitUser);
        StreamTableCommit commit = table.newCommit(commitUser);

        // Write multiple times to create overlapping level-0 files in the same bucket.
        int numRecords = 100;
        for (int i = 0; i < numRecords; i++) {
            write.write(rowData(1, i, (long) i));
        }
        commit.commit(0, write.prepareCommit(true, 0));

        for (int i = 0; i < numRecords; i++) {
            write.write(rowData(1, i, (long) (i + 1)));
        }
        commit.commit(1, write.prepareCommit(true, 1));
        write.close();
        commit.close();

        // Verify that withLimit takes effect through the table read path.
        int limit = 10;
        TableScan.Plan plan = table.newScan().plan();
        RecordReader<InternalRow> reader =
                table.newRead().withLimit(limit).createReader(plan.splits());
        AtomicInteger cnt = new AtomicInteger(0);
        reader.forEachRemaining(row -> cnt.incrementAndGet());
        assertThat(cnt.get()).isEqualTo(limit);
        reader.close();
    }

    @Test
    public void testReadWithLimitThroughTableReadPathMultiSplit() throws Exception {
        FileStoreTable table = createFileStoreTable(conf -> conf.set(BUCKET, 4));
        StreamTableWrite write = table.newWrite(commitUser);
        StreamTableCommit commit = table.newCommit(commitUser);

        int numRecords = 50;
        for (int i = 0; i < numRecords; i++) {
            write.write(rowData(1, i, (long) i));
        }
        commit.commit(0, write.prepareCommit(true, 0));

        for (int i = 0; i < numRecords; i++) {
            write.write(rowData(1, i, (long) (i + 1)));
        }
        commit.commit(1, write.prepareCommit(true, 1));
        write.close();
        commit.close();

        TableScan.Plan plan = table.newScan().plan();
        assertThat(plan.splits().size()).isGreaterThan(1);

        int limit = 10;
        RecordReader<InternalRow> reader =
                table.newRead().withLimit(limit).createReader(plan.splits());
        AtomicInteger cnt = new AtomicInteger(0);
        reader.forEachRemaining(row -> cnt.incrementAndGet());
        assertThat(cnt.get()).isEqualTo(limit);
        reader.close();
    }

    @Test
    public void testReadWithLimitThroughTableReadPathWithNonPrimaryKeyFilter() throws Exception {
        FileStoreTable table = createFileStoreTable();
        StreamTableWrite write = table.newWrite(commitUser);
        StreamTableCommit commit = table.newCommit(commitUser);

        int numRecords = 100;
        for (int i = 0; i < numRecords; i++) {
            write.write(rowData(1, i, (long) i));
        }
        commit.commit(0, write.prepareCommit(true, 0));

        for (int i = 0; i < numRecords; i++) {
            write.write(rowData(1, i, (long) (i + 1)));
        }
        commit.commit(1, write.prepareCommit(true, 1));
        write.close();
        commit.close();

        int limit = 10;
        Predicate nonPrimaryKeyFilter = new PredicateBuilder(ROW_TYPE).isNotNull(2);
        TableScan.Plan plan = table.newScan().withFilter(nonPrimaryKeyFilter).plan();
        assertThat(plan.splits()).hasSize(1);

        RecordReader<InternalRow> reader =
                table.newRead()
                        .withFilter(nonPrimaryKeyFilter)
                        .withLimit(limit)
                        .executeFilter()
                        .createReader(plan.splits());
        AtomicInteger cnt = new AtomicInteger(0);
        reader.forEachRemaining(row -> cnt.incrementAndGet());
        assertThat(cnt.get()).isEqualTo(limit);
        reader.close();
    }

    @Test
    public void testLimitKeepsRowsMatchingFilter() throws Exception {
        FileStoreTable table = createFileStoreTable();
        writeOverlappingL0Records(table, 100);

        // The reader may return rows which do not match, so it must not count them.
        ReadBuilder readBuilder =
                table.newReadBuilder()
                        .withFilter(new PredicateBuilder(ROW_TYPE).equal(2, 100L))
                        .withLimit(1);
        List<Split> splits = readBuilder.newScan().plan().splits();
        List<Integer> matching = new ArrayList<>();
        try (RecordReader<InternalRow> reader = readBuilder.newRead().createReader(splits)) {
            reader.forEachRemaining(
                    row -> {
                        if (row.getLong(2) == 100L) {
                            matching.add(row.getInt(1));
                        }
                    });
        }
        assertThat(matching).containsExactly(99);

        try (RecordReader<InternalRow> reader = readBuilder.newRead().createReader(splits.get(0))) {
            matching.clear();
            reader.forEachRemaining(
                    row -> {
                        if (row.getLong(2) == 100L) {
                            matching.add(row.getInt(1));
                        }
                    });
        }
        assertThat(matching).containsExactly(99);
    }

    @Test
    public void testLimitWithPartitionFilter() throws Exception {
        FileStoreTable table = createFileStoreTable();
        writeOverlappingL0Records(table, 100);

        ReadBuilder readBuilder =
                table.newReadBuilder()
                        .withFilter(new PredicateBuilder(ROW_TYPE).equal(0, 1))
                        .withLimit(10);
        AtomicInteger cnt = new AtomicInteger(0);
        try (RecordReader<InternalRow> reader =
                readBuilder.newRead().createReader(readBuilder.newScan().plan())) {
            reader.forEachRemaining(row -> cnt.incrementAndGet());
        }
        assertThat(cnt.get()).isEqualTo(10);
    }

    @Test
    public void testReadWithLimitThroughTableReadPathWithQueryAuthFilter() throws Exception {
        FileStoreTable table = createFileStoreTable();
        writeOverlappingL0Records(table, 100);

        int limit = 10;
        Predicate authFilter = new PredicateBuilder(ROW_TYPE).greaterOrEqual(1, 90);
        TableQueryAuthResult authResult = authResultWithFilter(authFilter);

        TableScan.Plan plan = table.newScan().plan();
        assertThat(plan.splits()).hasSize(1);
        List<Split> authSplits = wrapWithAuth(plan.splits(), authResult);

        RecordReader<InternalRow> reader =
                table.newRead().withLimit(limit).createReader(authSplits);
        AtomicInteger cnt = new AtomicInteger(0);
        reader.forEachRemaining(row -> cnt.incrementAndGet());
        assertThat(cnt.get()).isEqualTo(limit);
        reader.close();
    }

    @Test
    public void testReadWithLimitThroughSingleSplitCreateReaderWithQueryAuthFilter()
            throws Exception {
        FileStoreTable table = createFileStoreTable();
        writeOverlappingL0Records(table, 100);

        int limit = 10;
        Predicate authFilter = new PredicateBuilder(ROW_TYPE).greaterOrEqual(1, 50);
        TableQueryAuthResult authResult = authResultWithFilter(authFilter);

        TableScan.Plan plan = table.newScan().plan();
        assertThat(plan.splits()).hasSize(1);
        Split authSplit = wrapWithAuth(plan.splits(), authResult).get(0);

        RecordReader<InternalRow> reader = table.newRead().withLimit(limit).createReader(authSplit);
        AtomicInteger cnt = new AtomicInteger(0);
        reader.forEachRemaining(row -> cnt.incrementAndGet());
        assertThat(cnt.get()).isEqualTo(limit);
        reader.close();
    }

    @Test
    public void testReadWithLimitThroughSingleSplitCreateReaderWithNonPrimaryKeyFilter()
            throws Exception {
        FileStoreTable table = createFileStoreTable();
        writeOverlappingL0Records(table, 100);

        int limit = 10;
        Predicate nonPrimaryKeyFilter = new PredicateBuilder(ROW_TYPE).isNotNull(2);
        TableScan.Plan plan = table.newScan().withFilter(nonPrimaryKeyFilter).plan();
        assertThat(plan.splits()).hasSize(1);
        Split split = plan.splits().get(0);

        RecordReader<InternalRow> reader =
                table.newRead()
                        .withFilter(nonPrimaryKeyFilter)
                        .withLimit(limit)
                        .executeFilter()
                        .createReader(split);
        AtomicInteger cnt = new AtomicInteger(0);
        reader.forEachRemaining(row -> cnt.incrementAndGet());
        assertThat(cnt.get()).isEqualTo(limit);
        reader.close();
    }

    @Test
    public void testReadWithLimitThroughTableReadPathMultiSplitWithQueryAuthFilter()
            throws Exception {
        FileStoreTable table = createFileStoreTable(conf -> conf.set(BUCKET, 4));
        writeOverlappingL0Records(table, 50);

        int limit = 10;
        Predicate authFilter = new PredicateBuilder(ROW_TYPE).greaterOrEqual(1, 40);
        TableQueryAuthResult authResult = authResultWithFilter(authFilter);

        TableScan.Plan plan = table.newScan().plan();
        assertThat(plan.splits().size()).isGreaterThan(1);
        List<Split> authSplits = wrapWithAuth(plan.splits(), authResult);

        RecordReader<InternalRow> reader =
                table.newRead().withLimit(limit).createReader(authSplits);
        AtomicInteger cnt = new AtomicInteger(0);
        reader.forEachRemaining(row -> cnt.incrementAndGet());
        assertThat(cnt.get()).isEqualTo(limit);
        reader.close();
    }

    private void writeOverlappingL0Records(FileStoreTable table, int numRecords) throws Exception {
        StreamTableWrite write = table.newWrite(commitUser);
        StreamTableCommit commit = table.newCommit(commitUser);

        for (int i = 0; i < numRecords; i++) {
            write.write(rowData(1, i, (long) i));
        }
        commit.commit(0, write.prepareCommit(true, 0));

        for (int i = 0; i < numRecords; i++) {
            write.write(rowData(1, i, (long) (i + 1)));
        }
        commit.commit(1, write.prepareCommit(true, 1));
        write.close();
        commit.close();
    }

    private TableQueryAuthResult authResultWithFilter(Predicate predicate) {
        return new TableQueryAuthResult(
                Collections.singletonList(JsonSerdeUtil.toFlatJson(predicate)), null);
    }

    private List<Split> wrapWithAuth(List<Split> splits, TableQueryAuthResult authResult) {
        return splits.stream()
                .map(split -> new QueryAuthSplit(split, authResult))
                .collect(Collectors.toList());
    }
}
