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
import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.manifest.ManifestCommittable;
import org.apache.paimon.options.ExpireConfig;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.PostponeFixedBucketWriteBuilder;
import org.apache.paimon.table.sink.TableCommitImpl;
import org.apache.paimon.table.sink.TableWriteImpl;
import org.apache.paimon.table.source.IncrementalSplit;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.table.source.TableScan;
import org.apache.paimon.table.source.snapshot.TimeTravelUtil.InconsistentTagBucketException;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowKind;
import org.apache.paimon.utils.Pair;
import org.apache.paimon.utils.SnapshotManager;
import org.apache.paimon.utils.TagManager;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.apache.paimon.CoreOptions.INCREMENTAL_BETWEEN;
import static org.apache.paimon.CoreOptions.INCREMENTAL_BETWEEN_SCAN_MODE;
import static org.apache.paimon.CoreOptions.INCREMENTAL_BETWEEN_TIMESTAMP;
import static org.apache.paimon.CoreOptions.INCREMENTAL_TO_AUTO_TAG;
import static org.apache.paimon.data.BinaryString.fromString;
import static org.apache.paimon.io.DataFileTestUtils.row;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Test for {@link CoreOptions#INCREMENTAL_BETWEEN}. */
public class IncrementalTableTest extends TableTestBase {

    @Test
    public void testPrimaryKeyTable() throws Exception {
        Identifier identifier = identifier("T");
        Schema schema =
                Schema.newBuilder()
                        .column("pt", DataTypes.INT())
                        .column("pk", DataTypes.INT())
                        .column("col1", DataTypes.INT())
                        .partitionKeys("pt")
                        .primaryKey("pk", "pt")
                        .option("bucket", "1")
                        .build();
        catalog.createTable(identifier, schema, true);
        Table table = catalog.getTable(identifier);

        // snapshot 1: append
        write(
                table,
                GenericRow.of(1, 1, 1),
                GenericRow.of(1, 2, 1),
                GenericRow.of(1, 3, 1),
                GenericRow.of(2, 1, 1));

        // snapshot 2: append
        write(
                table,
                GenericRow.of(1, 1, 2),
                GenericRow.of(1, 2, 2),
                GenericRow.of(1, 4, 1),
                GenericRow.of(2, 1, 2));

        // snapshot 3: compact
        compact(table, row(1), 0);

        // snapshot 4: append
        write(
                table,
                GenericRow.of(1, 1, 3),
                GenericRow.of(1, 2, 3),
                GenericRow.of(2, 1, 3),
                GenericRow.of(2, 2, 1));

        // snapshot 5: append
        write(table, GenericRow.of(1, 1, 4), GenericRow.of(1, 2, 4), GenericRow.of(2, 1, 4));

        // snapshot 6: append
        write(table, GenericRow.of(1, 1, 5), GenericRow.of(1, 2, 5), GenericRow.of(2, 1, 5));

        List<InternalRow> result = read(table, Pair.of(INCREMENTAL_BETWEEN, "2,5"));
        assertThat(result)
                .containsExactlyInAnyOrder(
                        GenericRow.of(1, 1, 3),
                        GenericRow.of(1, 2, 3),
                        GenericRow.of(2, 1, 3),
                        GenericRow.of(2, 2, 1),
                        GenericRow.of(1, 1, 4),
                        GenericRow.of(1, 2, 4),
                        GenericRow.of(2, 1, 4));
    }

    @Test
    public void testAppendTable() throws Exception {
        Identifier identifier = identifier("T");
        Schema schema =
                Schema.newBuilder()
                        .column("pt", DataTypes.INT())
                        .column("pk", DataTypes.INT())
                        .column("col1", DataTypes.INT())
                        .partitionKeys("pt")
                        .build();
        catalog.createTable(identifier, schema, true);
        Table table = catalog.getTable(identifier);

        // snapshot 1: append
        write(
                table,
                GenericRow.of(1, 1, 1),
                GenericRow.of(1, 2, 1),
                GenericRow.of(1, 3, 1),
                GenericRow.of(2, 1, 1));

        // snapshot 2: append
        write(
                table,
                GenericRow.of(1, 1, 2),
                GenericRow.of(1, 2, 2),
                GenericRow.of(1, 4, 1),
                GenericRow.of(2, 1, 2));

        // snapshot 3: append
        write(
                table,
                GenericRow.of(1, 1, 3),
                GenericRow.of(1, 2, 3),
                GenericRow.of(2, 1, 3),
                GenericRow.of(2, 2, 1));

        // snapshot 4: append
        write(table, GenericRow.of(1, 1, 4), GenericRow.of(1, 2, 4), GenericRow.of(2, 1, 4));

        // snapshot 5: append
        write(table, GenericRow.of(1, 1, 5), GenericRow.of(1, 2, 5), GenericRow.of(2, 1, 5));

        List<InternalRow> result = read(table, Pair.of(INCREMENTAL_BETWEEN, "2,4"));
        assertThat(result)
                .containsExactlyInAnyOrder(
                        GenericRow.of(1, 1, 3),
                        GenericRow.of(1, 2, 3),
                        GenericRow.of(2, 1, 3),
                        GenericRow.of(2, 2, 1),
                        GenericRow.of(1, 1, 4),
                        GenericRow.of(1, 2, 4),
                        GenericRow.of(2, 1, 4));
    }

    @Test
    public void testAuditLog() throws Exception {
        Identifier identifier = identifier("T");
        Schema schema =
                Schema.newBuilder()
                        .column("pt", DataTypes.INT())
                        .column("pk", DataTypes.INT())
                        .column("col1", DataTypes.INT())
                        .partitionKeys("pt")
                        .primaryKey("pk", "pt")
                        .option("bucket", "1")
                        .build();
        catalog.createTable(identifier, schema, true);
        Table table = catalog.getTable(identifier);

        // snapshot 1: append
        write(
                table,
                GenericRow.of(1, 1, 1),
                GenericRow.of(1, 2, 1),
                GenericRow.of(1, 3, 1),
                GenericRow.of(2, 1, 1));

        // snapshot 2: append + and -
        write(
                table,
                GenericRow.ofKind(RowKind.DELETE, 1, 1, 1),
                GenericRow.ofKind(RowKind.DELETE, 1, 2, 1),
                GenericRow.of(1, 4, 1),
                GenericRow.of(2, 1, 2));

        // snapshot 3: append + and -
        write(
                table,
                GenericRow.ofKind(RowKind.DELETE, 1, 3, 1),
                GenericRow.of(1, 1, 2),
                GenericRow.of(2, 1, 3),
                GenericRow.of(2, 2, 1));

        Table auditLog = catalog.getTable(identifier("T$audit_log"));
        List<InternalRow> result = read(auditLog, Pair.of(INCREMENTAL_BETWEEN, "1,3"));
        assertThat(result)
                .containsExactlyInAnyOrder(
                        GenericRow.of(fromString("-D"), 1, 1, 1),
                        GenericRow.of(fromString("-D"), 1, 2, 1),
                        GenericRow.of(fromString("+I"), 1, 4, 1),
                        GenericRow.of(fromString("+I"), 2, 1, 2),
                        GenericRow.of(fromString("-D"), 1, 3, 1),
                        GenericRow.of(fromString("+I"), 1, 1, 2),
                        GenericRow.of(fromString("+I"), 2, 1, 3),
                        GenericRow.of(fromString("+I"), 2, 2, 1));
    }

    @ParameterizedTest
    @ValueSource(strings = {"lookup", "full-compaction"})
    public void testRenameRowDeduplicateIgnoreField(String changelogProducer) throws Exception {
        String ignoreFields = "changelog-producer.row-deduplicate-ignore-fields";
        Identifier identifier = identifier("T");
        catalog.createTable(
                identifier,
                Schema.newBuilder()
                        .column("k", DataTypes.INT())
                        .column("v", DataTypes.INT())
                        .column("t1", DataTypes.INT())
                        .column("t2", DataTypes.INT())
                        .primaryKey("k")
                        .option("bucket", "1")
                        .option("changelog-producer", changelogProducer)
                        .option("changelog-producer.row-deduplicate", "true")
                        .option(ignoreFields, "t1, t2")
                        .build(),
                false);
        writeAndFullCompact(catalog.getTable(identifier), GenericRow.of(1, 10, 1, 1));

        catalog.alterTable(identifier, SchemaChange.renameColumn("t2", "t3"), false);

        // only ignored columns change
        FileStoreTable table = (FileStoreTable) catalog.getTable(identifier);
        long renamed = table.latestSnapshot().get().id();
        writeAndFullCompact(table, GenericRow.of(1, 10, 2, 2));
        long ignored = table.latestSnapshot().get().id();
        assertThat(
                        read(
                                table,
                                Pair.of(INCREMENTAL_BETWEEN, renamed + "," + ignored),
                                Pair.of(INCREMENTAL_BETWEEN_SCAN_MODE, "changelog")))
                .isEmpty();

        // a compared column changes
        writeAndFullCompact(table, GenericRow.of(1, 11, 3, 3));
        long changed = table.latestSnapshot().get().id();
        assertThat(
                        read(
                                table,
                                Pair.of(INCREMENTAL_BETWEEN, ignored + "," + changed),
                                Pair.of(INCREMENTAL_BETWEEN_SCAN_MODE, "changelog")))
                .containsExactly(
                        GenericRow.ofKind(RowKind.UPDATE_BEFORE, 1, 10, 2, 2),
                        GenericRow.ofKind(RowKind.UPDATE_AFTER, 1, 11, 3, 3));

        // snapshots written before the rename are still readable
        assertThat(read(table, Pair.of(CoreOptions.SCAN_SNAPSHOT_ID, "1")))
                .containsExactly(GenericRow.of(1, 10, 1, 1));

        // renames in one alter are applied in order
        catalog.alterTable(
                identifier,
                Arrays.asList(
                        SchemaChange.renameColumn("t1", "tmp"),
                        SchemaChange.renameColumn("t3", "t1"),
                        SchemaChange.renameColumn("tmp", "t3")),
                false);
        assertThat(catalog.getTable(identifier).options()).containsEntry(ignoreFields, "t3,t1");
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "t"})
    public void testRenameThenSetRowDeduplicateIgnoreField(String initialIgnoreFields)
            throws Exception {
        String ignoreFields = "changelog-producer.row-deduplicate-ignore-fields";
        Identifier identifier = identifier("T");
        Schema.Builder schema =
                Schema.newBuilder()
                        .column("k", DataTypes.INT())
                        .column("t", DataTypes.INT())
                        .column("v", DataTypes.INT())
                        .primaryKey("k")
                        .option("bucket", "1")
                        .option("changelog-producer", "lookup")
                        .option("changelog-producer.row-deduplicate", "true");
        if (!initialIgnoreFields.isEmpty()) {
            schema.option(ignoreFields, initialIgnoreFields);
        }
        catalog.createTable(identifier, schema.build(), false);

        // the option refers to the added column, not to the renamed one
        catalog.alterTable(
                identifier,
                Arrays.asList(
                        SchemaChange.renameColumn("t", "event_time"),
                        SchemaChange.addColumn("t", DataTypes.INT()),
                        SchemaChange.setOption(ignoreFields, "t")),
                false);
        FileStoreTable table = (FileStoreTable) catalog.getTable(identifier);
        assertThat(table.options()).containsEntry(ignoreFields, "t");

        writeAndFullCompact(table, GenericRow.of(1, 10, 1, 1));
        long first = table.latestSnapshot().get().id();
        writeAndFullCompact(table, GenericRow.of(1, 11, 1, 1));
        long changed = table.latestSnapshot().get().id();
        assertThat(
                        read(
                                table,
                                Pair.of(INCREMENTAL_BETWEEN, first + "," + changed),
                                Pair.of(INCREMENTAL_BETWEEN_SCAN_MODE, "changelog")))
                .containsExactly(
                        GenericRow.ofKind(RowKind.UPDATE_BEFORE, 1, 10, 1, 1),
                        GenericRow.ofKind(RowKind.UPDATE_AFTER, 1, 11, 1, 1));

        // a rename after SET is applied, a RESET after a rename removes the option
        catalog.alterTable(
                identifier,
                Arrays.asList(
                        SchemaChange.setOption(ignoreFields, "v"),
                        SchemaChange.renameColumn("v", "v2")),
                false);
        assertThat(catalog.getTable(identifier).options()).containsEntry(ignoreFields, "v2");
        catalog.alterTable(
                identifier,
                Arrays.asList(
                        SchemaChange.renameColumn("v2", "v3"),
                        SchemaChange.removeOption(ignoreFields)),
                false);
        assertThat(catalog.getTable(identifier).options()).doesNotContainKey(ignoreFields);
    }

    @ParameterizedTest
    @ValueSource(strings = {"price,USD", " quote", "quote "})
    public void testRenameRowDeduplicateIgnoreFieldToUnsupportedName(String newName)
            throws Exception {
        String ignoreFields = "changelog-producer.row-deduplicate-ignore-fields";
        Identifier identifier = identifier("T");
        catalog.createTable(
                identifier,
                Schema.newBuilder()
                        .column("k", DataTypes.INT())
                        .column("quote", DataTypes.INT())
                        .column("price", DataTypes.INT())
                        .primaryKey("k")
                        .option("bucket", "1")
                        .option("changelog-producer", "lookup")
                        .option("changelog-producer.row-deduplicate", "true")
                        .option(ignoreFields, "quote")
                        .build(),
                false);

        // the option would be read as other column names
        assertThatThrownBy(
                        () ->
                                catalog.alterTable(
                                        identifier,
                                        SchemaChange.renameColumn("quote", newName),
                                        false))
                .hasMessageContaining(ignoreFields);
        FileStoreTable table = (FileStoreTable) catalog.getTable(identifier);
        assertThat(table.options()).containsEntry(ignoreFields, "quote");
        assertThat(table.rowType().getFieldNames()).containsExactly("k", "quote", "price");

        // the name is fine for a column that is not ignored
        catalog.alterTable(
                identifier,
                Arrays.asList(
                        SchemaChange.removeOption(ignoreFields),
                        SchemaChange.renameColumn("quote", newName),
                        SchemaChange.setOption(ignoreFields, "price")),
                false);
        table = (FileStoreTable) catalog.getTable(identifier);
        assertThat(table.options()).containsEntry(ignoreFields, "price");
        assertThat(table.rowType().getFieldNames()).containsExactly("k", newName, "price");
    }

    private void writeAndFullCompact(Table table, GenericRow row) throws Exception {
        write(table, ioManager, row);
        compact(table, BinaryRow.EMPTY_ROW, 0, ioManager, true);
    }

    @Test
    public void testTagIncremental() throws Exception {
        Identifier identifier = identifier("T");
        Schema schema =
                Schema.newBuilder()
                        .column("pt", DataTypes.INT())
                        .column("pk", DataTypes.INT())
                        .column("col1", DataTypes.INT())
                        .partitionKeys("pt")
                        .primaryKey("pk", "pt")
                        .option("bucket", "1")
                        .build();
        catalog.createTable(identifier, schema, true);
        Table table = catalog.getTable(identifier);
        Table auditLog = catalog.getTable(identifier("T$audit_log"));

        // snapshot 1: append
        write(
                table,
                GenericRow.of(1, 1, 1),
                GenericRow.of(1, 2, 1),
                GenericRow.of(1, 3, 1),
                GenericRow.of(1, 4, 1),
                GenericRow.of(1, 5, 1),
                GenericRow.of(2, 1, 1));

        // snapshot 2: append
        write(
                table,
                // DELETE
                GenericRow.ofKind(RowKind.DELETE, 1, 1, 1),
                // UPDATE
                GenericRow.of(1, 2, 2),
                // NEW
                GenericRow.of(1, 6, 1));

        // snapshot 3: compact
        compact(table, row(1), 0);

        table.createTag("TAG1", 1);
        table.createTag("TAG2", 2);
        table.createTag("TAG3", 3);

        // read tag1 tag2
        List<InternalRow> result = read(table, Pair.of(INCREMENTAL_BETWEEN, "TAG1,TAG2"));
        assertThat(result)
                .containsExactlyInAnyOrder(GenericRow.of(1, 2, 2), GenericRow.of(1, 6, 1));
        result = read(auditLog, Pair.of(INCREMENTAL_BETWEEN, "TAG1,TAG2"));
        assertThat(result)
                .containsExactlyInAnyOrder(
                        GenericRow.of(fromString("-D"), 1, 1, 1),
                        GenericRow.of(fromString("+I"), 1, 2, 2),
                        GenericRow.of(fromString("+I"), 1, 6, 1));

        // read tag1 tag3
        result = read(table, Pair.of(INCREMENTAL_BETWEEN, "TAG1,TAG3"));
        assertThat(result)
                .containsExactlyInAnyOrder(GenericRow.of(1, 2, 2), GenericRow.of(1, 6, 1));

        // read tag1 tag3 auditLog
        result = read(auditLog, Pair.of(INCREMENTAL_BETWEEN, "TAG1,TAG3"));
        assertThat(result)
                .containsExactlyInAnyOrder(
                        GenericRow.of(fromString("-D"), 1, 1, 1),
                        GenericRow.of(fromString("+I"), 1, 2, 2),
                        GenericRow.of(fromString("+I"), 1, 6, 1));

        // read tag1 tag3 projection
        result = read(table, new int[] {1}, Pair.of(INCREMENTAL_BETWEEN, "TAG1,TAG3"));
        assertThat(result).containsExactlyInAnyOrder(GenericRow.of(2), GenericRow.of(6));

        assertThatThrownBy(() -> read(table, Pair.of(INCREMENTAL_BETWEEN, "TAG2,TAG1")))
                .hasMessageContaining(
                        "Tag end TAG1 with snapshot id 1 should be >= tag start TAG2 with snapshot id 2");
    }

    @ParameterizedTest(name = "{0}, dv merge-on-read {1}")
    @MethodSource("mergeModes")
    public void testTagIncrementalMergesUnchangedFiles(String mode, boolean dvMergeOnRead)
            throws Exception {
        Identifier identifier = identifier("T");
        Schema.Builder schema =
                Schema.newBuilder()
                        .column("pk", DataTypes.INT())
                        .column("col1", DataTypes.INT())
                        .column("col2", DataTypes.INT())
                        .primaryKey("pk")
                        .option("bucket", "1")
                        .option("write-only", "true");
        if (dvMergeOnRead) {
            // level 0 files are read and merged with the other files
            schema.option("deletion-vectors.enabled", "true")
                    .option("deletion-vectors.merge-on-read", "true");
        }
        GenericRow current;
        boolean changed = true;
        switch (mode) {
            case "aggregation":
                schema.option("merge-engine", "aggregation")
                        .option("fields.col1.aggregate-function", "sum");
                current = GenericRow.of(1, 105, 1);
                break;
            case "partial-update":
                schema.option("merge-engine", "partial-update");
                current = GenericRow.of(1, 5, 1);
                break;
            default:
                // the new record has a smaller sequence, so the row does not change
                schema.option("sequence.field", "col1");
                current = GenericRow.of(1, 100, 1);
                changed = false;
        }
        catalog.createTable(identifier, schema.build(), true);
        Table table = catalog.getTable(identifier);

        // snapshot 1 and 2: two files with different key ranges
        write(table, GenericRow.of(1, 100, 1), GenericRow.of(2, 7, 7));
        write(table, GenericRow.of(10, 1, 1));
        // snapshot 3: only overlaps with the file of snapshot 1
        write(table, GenericRow.of(1, 5, null));

        table.createTag("TAG1", 2);
        table.createTag("TAG2", 3);

        // the row of key 1 in TAG2, it is in the diff only if it differs from TAG1
        assertThat(read(table)).contains(current);
        List<InternalRow> expected =
                changed ? Collections.singletonList(current) : Collections.emptyList();
        assertThat(read(table, Pair.of(INCREMENTAL_BETWEEN, "TAG1,TAG2")))
                .containsExactlyElementsOf(expected);
        assertThat(
                        read(
                                table,
                                Pair.of(INCREMENTAL_BETWEEN, "2,3"),
                                Pair.of(INCREMENTAL_BETWEEN_SCAN_MODE, "diff")))
                .containsExactlyElementsOf(expected);

        // the unchanged file of snapshot 2 does not overlap with the new file and is not read
        IncrementalSplit split = incrementalSplit(table, "TAG1,TAG2");
        assertThat(split.beforeFiles()).hasSize(1);
        assertThat(split.afterFiles()).hasSize(2);
    }

    private static Stream<Arguments> mergeModes() {
        return Stream.of("aggregation", "partial-update", "sequence-field")
                .flatMap(mode -> Stream.of(Arguments.of(mode, false), Arguments.of(mode, true)));
    }

    @Test
    public void testDeletionVectorIncrementalSkipsMergedFiles() throws Exception {
        Identifier identifier = identifier("T");
        Schema schema =
                Schema.newBuilder()
                        .column("pk", DataTypes.INT())
                        .column("col1", DataTypes.INT())
                        .column("col2", DataTypes.INT())
                        .primaryKey("pk")
                        .option("bucket", "1")
                        .option("sequence.field", "col1")
                        .option("deletion-vectors.enabled", "true")
                        .option("deletion-vectors.merge-on-read", "true")
                        .build();
        catalog.createTable(identifier, schema, true);
        Table table = catalog.getTable(identifier);

        // every write is compacted, so no file stays at level 0
        write(table, ioManager, GenericRow.of(1, 100, 1), GenericRow.of(20, 7, 7));
        write(table, ioManager, GenericRow.of(10, 1, 1));
        table.createTag("TAG1", table.latestSnapshot().get().id());
        write(table, ioManager, GenericRow.of(1, 200, null));
        table.createTag("TAG2", table.latestSnapshot().get().id());

        assertThat(read(table, Pair.of(INCREMENTAL_BETWEEN, "TAG1,TAG2")))
                .containsExactly(GenericRow.of(1, 200, null));
        // the file of key 10 overlaps with the changed file of key 1 and 20, but is merged already
        IncrementalSplit split = incrementalSplit(table, "TAG1,TAG2");
        assertThat(split.beforeFiles()).hasSize(1);
        assertThat(split.afterFiles()).hasSize(2);
    }

    @Test
    public void testTagIncrementalReadsOnlyFilesOverlappingChanges() throws Exception {
        Identifier identifier = identifier("T");
        Schema schema =
                Schema.newBuilder()
                        .column("pk", DataTypes.INT())
                        .column("v", DataTypes.INT())
                        .primaryKey("pk")
                        .option("bucket", "1")
                        .option("write-only", "true")
                        .option("merge-engine", "aggregation")
                        .option("fields.v.aggregate-function", "sum")
                        .build();
        catalog.createTable(identifier, schema, true);
        Table table = catalog.getTable(identifier);

        // the key ranges of the files overlap in a chain: [0, 12], [10, 22], ...
        for (int i = 0; i < 24; i++) {
            write(table, GenericRow.of(10 * i, 1), GenericRow.of(10 * i + 12, 1));
        }
        write(table, GenericRow.of(0, 2));
        table.createTag("TAG1", 24);
        table.createTag("TAG2", 25);

        assertThat(read(table, Pair.of(INCREMENTAL_BETWEEN, "TAG1,TAG2")))
                .containsExactly(GenericRow.of(0, 3));
        // only the first file can hold key 0
        IncrementalSplit split = incrementalSplit(table, "TAG1,TAG2");
        assertThat(split.beforeFiles()).hasSize(1);
        assertThat(split.afterFiles()).hasSize(2);

        // the changed ranges [0, 15] and [10, 100] are merged into [0, 100]
        write(table, GenericRow.of(0, 1), GenericRow.of(15, 1));
        write(table, GenericRow.of(10, 1), GenericRow.of(100, 1));
        table.createTag("TAG3", 27);
        assertThat(read(table, Pair.of(INCREMENTAL_BETWEEN, "TAG2,TAG3")))
                .containsExactlyInAnyOrder(
                        GenericRow.of(0, 4),
                        GenericRow.of(10, 2),
                        GenericRow.of(15, 1),
                        GenericRow.of(100, 2));
        // the files of the first 11 commits and the one with key 0
        split = incrementalSplit(table, "TAG2,TAG3");
        assertThat(split.beforeFiles()).hasSize(12);
        assertThat(split.afterFiles()).hasSize(14);

        // [10, 20] lies in [0, 100], and the files between 100 and 200 are not read
        write(table, GenericRow.of(0, 1), GenericRow.of(100, 1));
        write(table, GenericRow.of(10, 1), GenericRow.of(20, 1));
        write(table, GenericRow.of(200, 1));
        table.createTag("TAG4", 30);
        assertThat(read(table, Pair.of(INCREMENTAL_BETWEEN, "TAG3,TAG4")))
                .containsExactlyInAnyOrder(
                        GenericRow.of(0, 5),
                        GenericRow.of(10, 3),
                        GenericRow.of(20, 2),
                        GenericRow.of(100, 3),
                        GenericRow.of(200, 2));
        split = incrementalSplit(table, "TAG3,TAG4");
        assertThat(split.beforeFiles()).hasSize(16);
        assertThat(split.afterFiles()).hasSize(19);
    }

    private static IncrementalSplit incrementalSplit(Table table, String between) {
        List<Split> splits =
                table.copy(Collections.singletonMap(INCREMENTAL_BETWEEN.key(), between))
                        .newReadBuilder()
                        .newScan()
                        .plan()
                        .splits();
        assertThat(splits).hasSize(1);
        return (IncrementalSplit) splits.get(0);
    }

    @Test
    public void testAppendTableTag() throws Exception {
        Identifier identifier = identifier("T");
        Schema schema =
                Schema.newBuilder()
                        .column("pt", DataTypes.INT())
                        .column("pk", DataTypes.INT())
                        .column("col1", DataTypes.INT())
                        .partitionKeys("pt")
                        .build();
        catalog.createTable(identifier, schema, true);
        Table table = catalog.getTable(identifier);

        write(table, GenericRow.of(1, 1, 1));
        write(table, GenericRow.of(1, 1, 2));

        table.createTag("TAG1", 1);
        table.createTag("TAG2", 2);

        assertThat(read(table, Pair.of(INCREMENTAL_BETWEEN, "TAG1,TAG2")))
                .containsExactlyInAnyOrder(GenericRow.of(1, 1, 2));
    }

    @Test
    public void testIncrementalToTagFirst() throws Exception {
        Identifier identifier = identifier("T");
        Schema schema =
                Schema.newBuilder()
                        .column("a", DataTypes.INT())
                        .column("b", DataTypes.STRING())
                        .primaryKey("a")
                        .option("bucket", "1")
                        .build();
        catalog.createTable(identifier, schema, false);
        FileStoreTable table = (FileStoreTable) catalog.getTable(identifier);

        write(table, GenericRow.of(1, BinaryString.fromString("a")));
        write(table, GenericRow.of(2, BinaryString.fromString("b")));
        write(table, GenericRow.of(3, BinaryString.fromString("c")));

        table.createTag("1", 1);
        table.createTag("3", 2);

        assertThat(read(table, Pair.of(INCREMENTAL_BETWEEN, "1,3")))
                .containsExactlyInAnyOrder(GenericRow.of(2, BinaryString.fromString("b")));
    }

    @Test
    public void testIncrementalToAutoTag() throws Exception {
        Identifier identifier = identifier("T");
        Schema schema =
                Schema.newBuilder()
                        .column("a", DataTypes.INT())
                        .column("b", DataTypes.STRING())
                        .primaryKey("a")
                        .option("bucket", "1")
                        .option("tag.automatic-creation", "watermark")
                        .option("tag.creation-period", "daily")
                        .build();
        catalog.createTable(identifier, schema, false);
        FileStoreTable table = (FileStoreTable) catalog.getTable(identifier);

        TableWriteImpl<?> write = table.newWrite(commitUser);
        TableCommitImpl commit = table.newCommit(commitUser).ignoreEmptyCommit(false);

        write.write(GenericRow.of(1, BinaryString.fromString("a")));
        List<CommitMessage> commitMessages = write.prepareCommit(false, 0);
        commit.commit(new ManifestCommittable(0, utcMills("2024-12-02T10:00:00"), commitMessages));

        write.write(GenericRow.of(2, BinaryString.fromString("b")));
        commitMessages = write.prepareCommit(false, 1);
        commit.commit(new ManifestCommittable(1, utcMills("2024-12-03T10:00:00"), commitMessages));

        write.write(GenericRow.of(3, BinaryString.fromString("c")));
        commitMessages = write.prepareCommit(false, 2);
        commit.commit(new ManifestCommittable(2, utcMills("2024-12-05T10:00:00"), commitMessages));

        assertIncrementalToAutoTag(table);
    }

    @Test
    public void testIncrementalToAutoTagWithManualTag() throws Exception {
        Identifier identifier = identifier("T");
        Schema schema =
                Schema.newBuilder()
                        .column("a", DataTypes.INT())
                        .column("b", DataTypes.STRING())
                        .primaryKey("a")
                        .option("bucket", "1")
                        .option("tag.creation-period", "daily")
                        .build();
        catalog.createTable(identifier, schema, false);
        FileStoreTable table = (FileStoreTable) catalog.getTable(identifier);

        BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();

        try (BatchTableWrite write = writeBuilder.newWrite();
                BatchTableCommit commit = writeBuilder.newCommit()) {
            write.write(GenericRow.of(1, BinaryString.fromString("a")));
            commit.commit(write.prepareCommit());
            table.createTag("2024-12-01");
        }

        try (BatchTableWrite write = writeBuilder.newWrite();
                BatchTableCommit commit = writeBuilder.newCommit()) {
            write.write(GenericRow.of(2, BinaryString.fromString("b")));
            commit.commit(write.prepareCommit());
            table.createTag("2024-12-02");
        }

        try (BatchTableWrite write = writeBuilder.newWrite();
                BatchTableCommit commit = writeBuilder.newCommit()) {
            write.write(GenericRow.of(3, BinaryString.fromString("c")));
            commit.commit(write.prepareCommit());
            table.createTag("2024-12-04");
        }

        assertIncrementalToAutoTag(table);
    }

    private void assertIncrementalToAutoTag(FileStoreTable table) throws Exception {
        TagManager tagManager = table.tagManager();
        assertThat(tagManager.allTagNames()).containsOnly("2024-12-01", "2024-12-02", "2024-12-04");

        assertThat(read(table, Pair.of(INCREMENTAL_TO_AUTO_TAG, "2024-12-01"))).isEmpty();
        assertThat(read(table, Pair.of(INCREMENTAL_TO_AUTO_TAG, "2024-12-02")))
                .containsExactly(GenericRow.of(2, BinaryString.fromString("b")));
        assertThat(read(table, Pair.of(INCREMENTAL_TO_AUTO_TAG, "2024-12-03"))).isEmpty();
        assertThat(read(table, Pair.of(INCREMENTAL_TO_AUTO_TAG, "2024-12-04")))
                .containsExactly(GenericRow.of(3, BinaryString.fromString("c")));

        // validate after snapshot expire
        table.newExpireSnapshots()
                .config(ExpireConfig.builder().snapshotRetainMax(1).snapshotRetainMin(1).build())
                .expire();
        assertThat(table.snapshotManager().snapshotCount()).isEqualTo(1);

        assertThat(read(table, Pair.of(INCREMENTAL_TO_AUTO_TAG, "2024-12-01"))).isEmpty();
        assertThat(read(table, Pair.of(INCREMENTAL_TO_AUTO_TAG, "2024-12-02")))
                .containsExactly(GenericRow.of(2, BinaryString.fromString("b")));
        assertThat(read(table, Pair.of(INCREMENTAL_TO_AUTO_TAG, "2024-12-03"))).isEmpty();
        assertThat(read(table, Pair.of(INCREMENTAL_TO_AUTO_TAG, "2024-12-04")))
                .containsExactly(GenericRow.of(3, BinaryString.fromString("c")));
    }

    @Test
    public void testDeletionVectorTable() throws Exception {
        Identifier identifier = identifier("T");
        Schema schema =
                Schema.newBuilder()
                        .column("a", DataTypes.INT())
                        .column("b", DataTypes.INT())
                        .primaryKey("a")
                        .option("bucket", "1")
                        .option("deletion-vectors.enabled", "true")
                        .build();
        catalog.createTable(identifier, schema, true);
        FileStoreTable table = (FileStoreTable) catalog.getTable(identifier);

        write(table, ioManager, GenericRow.of(1, 1), GenericRow.of(2, 1));
        write(table, ioManager, GenericRow.of(1, 2), GenericRow.of(3, 1));

        long latest = table.snapshotManager().latestSnapshotId();
        assertThat(read(table, Pair.of(INCREMENTAL_BETWEEN, "0," + latest)))
                .containsExactlyInAnyOrder(
                        GenericRow.of(1, 1),
                        GenericRow.of(2, 1),
                        GenericRow.of(1, 2),
                        GenericRow.of(3, 1));
    }

    @Test
    public void testDeletionVectorTableWithInputChangelog() throws Exception {
        Identifier identifier = identifier("T");
        Schema schema =
                Schema.newBuilder()
                        .column("pt", DataTypes.INT())
                        .column("pk", DataTypes.INT())
                        .column("col1", DataTypes.INT())
                        .partitionKeys("pt")
                        .primaryKey("pk", "pt")
                        .option("bucket", "1")
                        .option("changelog-producer", "input")
                        .option("deletion-vectors.enabled", "true")
                        .build();
        catalog.createTable(identifier, schema, true);
        Table table = catalog.getTable(identifier);

        write(
                table,
                ioManager,
                GenericRow.of(1, 1, 1),
                GenericRow.of(1, 2, 1),
                GenericRow.of(1, 3, 1),
                GenericRow.of(2, 1, 1));

        compact(table, row(1), 0, ioManager, true);

        write(
                table,
                ioManager,
                GenericRow.ofKind(RowKind.DELETE, 1, 1, 1),
                GenericRow.ofKind(RowKind.DELETE, 1, 2, 1),
                GenericRow.of(1, 4, 1),
                GenericRow.of(2, 1, 2));

        assertThat(read(table, Pair.of(INCREMENTAL_BETWEEN, "1,3")))
                .containsExactlyInAnyOrder(
                        GenericRow.ofKind(RowKind.DELETE, 1, 1, 1),
                        GenericRow.ofKind(RowKind.DELETE, 1, 2, 1),
                        GenericRow.of(1, 4, 1),
                        GenericRow.of(2, 1, 2));
    }

    @Test
    public void testIncrementalEmptyResult() throws Exception {
        Identifier identifier = identifier("T");
        Schema schema =
                Schema.newBuilder()
                        .column("a", DataTypes.INT())
                        .column("b", DataTypes.STRING())
                        .primaryKey("a")
                        .option("bucket", "1")
                        .build();
        catalog.createTable(identifier, schema, false);
        FileStoreTable table = (FileStoreTable) catalog.getTable(identifier);

        // no snapshot
        assertThat(read(table, Pair.of(INCREMENTAL_BETWEEN, "1,2"))).isEmpty();
        assertThat(read(table, Pair.of(INCREMENTAL_BETWEEN_TIMESTAMP, "2025-01-01,2025-01-02")))
                .isEmpty();

        TableWriteImpl<?> write = table.newWrite(commitUser);
        TableCommitImpl commit = table.newCommit(commitUser).ignoreEmptyCommit(false);
        SnapshotManager snapshotManager = table.snapshotManager();

        write.write(GenericRow.of(1, BinaryString.fromString("a")));
        List<CommitMessage> commitMessages = write.prepareCommit(false, 0);
        commit.commit(0, commitMessages);

        write.write(GenericRow.of(2, BinaryString.fromString("b")));
        commitMessages = write.prepareCommit(false, 1);
        commit.commit(1, commitMessages);

        table.createTag("tag1", 1);

        long earliestTimestamp = snapshotManager.earliestSnapshot().timeMillis();
        long latestTimestamp = snapshotManager.latestSnapshot().timeMillis();

        // same tag
        assertThat(read(table, Pair.of(INCREMENTAL_BETWEEN, "tag1,tag1"))).isEmpty();

        // same snapshot
        assertThat(read(table, Pair.of(INCREMENTAL_BETWEEN, "1,1"))).isEmpty();

        // same timestamp
        assertThat(read(table, Pair.of(INCREMENTAL_BETWEEN_TIMESTAMP, "2025-01-01,2025-01-01")))
                .isEmpty();

        // startTimestamp > latestSnapshot.timeMillis()
        assertThat(
                        read(
                                table,
                                Pair.of(
                                        INCREMENTAL_BETWEEN_TIMESTAMP,
                                        String.format(
                                                "%s,%s",
                                                latestTimestamp + 1, latestTimestamp + 2))))
                .isEmpty();

        // endTimestamp < earliestSnapshot.timeMillis()
        assertThat(
                        read(
                                table,
                                Pair.of(
                                        INCREMENTAL_BETWEEN_TIMESTAMP,
                                        String.format(
                                                "%s,%s",
                                                earliestTimestamp - 2, earliestTimestamp - 1))))
                .isEmpty();
    }

    @Test
    public void testPostponeSameBucketNumberWithDifferentActiveBuckets() throws Exception {
        Identifier identifier = identifier("T");
        Schema schema =
                Schema.newBuilder()
                        .column("pk", DataTypes.INT())
                        .column("col1", DataTypes.INT())
                        .primaryKey("pk")
                        .option("bucket", String.valueOf(BucketMode.POSTPONE_BUCKET))
                        .build();
        catalog.createTable(identifier, schema, true);
        FileStoreTable table = (FileStoreTable) catalog.getTable(identifier);

        PostponeFixedBucketWriteBuilder builder = table.newPostponeFixedBucketWriteBuilder();
        try (TableWriteImpl<?> write = builder.newWrite();
                BatchTableCommit commit = builder.newCommit()) {
            write.writeAndReturn(GenericRow.of(1, 1), 0, 2);
            commit.commit(write.prepareCommit());
        }
        table.createTag("TAG1", 1);

        try (TableWriteImpl<?> write = builder.newWrite();
                BatchTableCommit commit = builder.newCommit()) {
            write.writeAndReturn(GenericRow.of(2, 2), 1, 2);
            commit.commit(write.prepareCommit());
        }
        table.createTag("TAG2", 2);

        assertThat(read(table, Pair.of(INCREMENTAL_BETWEEN, "TAG1,TAG2")))
                .containsExactly(GenericRow.of(2, 2));
    }

    @ParameterizedTest
    @ValueSource(ints = {8, -1})
    public void testShardPruningBeforeDiff(int bucketCount) throws Exception {
        Identifier identifier = identifier("T");
        catalog.createTable(
                identifier,
                Schema.newBuilder()
                        .column("pk", DataTypes.INT())
                        .column("v", DataTypes.INT())
                        .primaryKey("pk")
                        .option("bucket", String.valueOf(bucketCount))
                        .option("bucket-function.type", "mod")
                        .build(),
                false);
        FileStoreTable table = (FileStoreTable) catalog.getTable(identifier);
        writeWithBucketAssigner(
                table,
                row -> row.getInt(0),
                IntStream.range(0, 8)
                        .mapToObj(i -> GenericRow.of(i, i))
                        .toArray(InternalRow[]::new));
        Snapshot before = table.snapshotManager().latestSnapshot();
        writeWithBucketAssigner(table, row -> row.getInt(0), GenericRow.of(3, 30));
        Snapshot after = table.snapshotManager().latestSnapshot();
        List<Integer> changes = new ArrayList<>();
        for (int shard = 0; shard < 8; shard++) {
            Set<Integer> buckets = ConcurrentHashMap.newKeySet();
            TableScan.Plan plan =
                    table.newSnapshotReader()
                            .withSnapshot(after)
                            .withShard(shard, 8)
                            .withManifestEntryFilter(
                                    entry -> {
                                        buckets.add(entry.bucket());
                                        return true;
                                    })
                            .readIncrementalDiff(before);
            assertThat(buckets).containsExactly(shard);
            table.newReadBuilder()
                    .newRead()
                    .createReader(plan)
                    .forEachRemaining(row -> changes.add(row.getInt(1)));
        }
        assertThat(changes).containsExactly(30);
    }

    @ParameterizedTest
    @CsvSource({"deduplicate,true", "first-row,false", "deduplicate,false"})
    public void testShardedDiffAcrossBucketRescale(String engine, boolean dv) throws Exception {
        Identifier identifier = identifier("T");
        catalog.createTable(
                identifier,
                Schema.newBuilder()
                        .column("pk", DataTypes.INT())
                        .column("v", DataTypes.INT())
                        .primaryKey("pk")
                        .option("bucket", "2")
                        .option("bucket-function.type", "mod")
                        .option("merge-engine", engine)
                        .option("deletion-vectors.enabled", String.valueOf(dv))
                        .build(),
                false);
        FileStoreTable table = (FileStoreTable) catalog.getTable(identifier);
        write(table, ioManager, GenericRow.of(2, 2));
        table.createTag("initial", table.snapshotManager().latestSnapshotId());
        write(table, ioManager, GenericRow.of(1, 1));
        table.createTag("before", table.snapshotManager().latestSnapshotId());
        Table same =
                table.copy(Collections.singletonMap(INCREMENTAL_BETWEEN.key(), "initial,before"));
        List<Integer> keys = new ArrayList<>();
        for (int shard = 0; shard < 2; shard++) {
            ReadBuilder builder = same.newReadBuilder().withShard(shard, 2);
            builder.newRead()
                    .createReader(builder.newScan().plan())
                    .forEachRemaining(row -> keys.add(row.getInt(0)));
        }
        assertThat(keys).containsExactly(1);

        catalog.alterTable(identifier, SchemaChange.setOption("bucket", "4"), false);
        table = (FileStoreTable) catalog.getTable(identifier);
        overwriteKeys(table, 1, 2);
        table.createTag("after", table.snapshotManager().latestSnapshotId());
        Table diff =
                table.copy(Collections.singletonMap(INCREMENTAL_BETWEEN.key(), "before,after"));
        assertThat(read(table, Pair.of(INCREMENTAL_BETWEEN, "before,after"))).isEmpty();
        // Keep both snapshots visible even when the shard uses file names.
        assertThatThrownBy(() -> diff.newReadBuilder().withShard(0, 1).newScan().plan())
                .isInstanceOf(InconsistentTagBucketException.class);
    }

    @ParameterizedTest
    @CsvSource({"true,true", "true,false", "false,false"})
    public void testShardedDiffWhenRescaleMovesAllKeys(boolean dv, boolean mergeOnRead)
            throws Exception {
        Identifier identifier = identifier("T");
        catalog.createTable(
                identifier,
                Schema.newBuilder()
                        .column("pt", DataTypes.INT())
                        .column("pk", DataTypes.INT())
                        .column("v", DataTypes.INT())
                        .partitionKeys("pt")
                        .primaryKey("pt", "pk")
                        .option("bucket", "2")
                        .option("bucket-function.type", "mod")
                        .option("deletion-vectors.enabled", String.valueOf(dv))
                        .option("deletion-vectors.merge-on-read", String.valueOf(mergeOnRead))
                        .build(),
                false);
        FileStoreTable table = (FileStoreTable) catalog.getTable(identifier);
        write(table, ioManager, GenericRow.of(1, 2, 0), GenericRow.of(1, 6, 1));
        table.createTag("before", table.snapshotManager().latestSnapshotId());
        // a new partition has nothing to compare
        write(table, ioManager, GenericRow.of(2, 2, 0));
        table.createTag("new_partition", table.snapshotManager().latestSnapshotId());
        assertThat(readKeysOfShard(table, "before,new_partition", 0)).containsExactly(2);

        // all keys move from bucket 0 to bucket 2, which belong to different shards
        catalog.alterTable(identifier, SchemaChange.setOption("bucket", "4"), false);
        table = (FileStoreTable) catalog.getTable(identifier);
        BatchWriteBuilder builder = table.newBatchWriteBuilder().withOverwrite();
        try (BatchTableWrite write = builder.newWrite();
                BatchTableCommit commit = builder.newCommit()) {
            write.withIOManager(ioManager);
            write.write(GenericRow.of(1, 2, 0));
            write.write(GenericRow.of(1, 6, 1));
            commit.commit(write.prepareCommit());
        }
        table.createTag("after", table.snapshotManager().latestSnapshotId());
        assertThat(read(table, Pair.of(INCREMENTAL_BETWEEN, "new_partition,after"))).isEmpty();
        FileStoreTable rescaled = table;
        for (int shard : new int[] {0, 2}) {
            assertThatThrownBy(() -> readKeysOfShard(rescaled, "new_partition,after", shard))
                    .isInstanceOf(InconsistentTagBucketException.class);
        }
    }

    private List<Integer> readKeysOfShard(Table table, String between, int shard) throws Exception {
        ReadBuilder builder =
                table.copy(Collections.singletonMap(INCREMENTAL_BETWEEN.key(), between))
                        .newReadBuilder()
                        .withShard(shard, 3);
        List<Integer> keys = new ArrayList<>();
        builder.newRead()
                .createReader(builder.newScan().plan())
                .forEachRemaining(row -> keys.add(row.getInt(1)));
        return keys;
    }

    @Test
    public void testFixedBucketRescaleWithDeletionVectors() throws Exception {
        Identifier identifier = identifier("T");
        Schema schema =
                Schema.newBuilder()
                        .column("pk", DataTypes.INT())
                        .column("v", DataTypes.INT())
                        .primaryKey("pk")
                        .option("bucket", "2")
                        .option("bucket-function.type", "mod")
                        .option("deletion-vectors.enabled", "true")
                        .build();
        catalog.createTable(identifier, schema, false);
        FileStoreTable table = (FileStoreTable) catalog.getTable(identifier);
        write(table, ioManager, GenericRow.of(0, 0), GenericRow.of(2, 2));
        table.createTag("before", table.snapshotManager().latestSnapshotId());

        catalog.alterTable(identifier, SchemaChange.setOption("bucket", "4"), false);
        table = (FileStoreTable) catalog.getTable(identifier);
        overwriteKeys(table, 0, 2, 6);
        // Bucket 2 shares a diff split with bucket 0. Its deletion vector must follow the file.
        write(table, ioManager, GenericRow.ofKind(RowKind.DELETE, 2, 2));
        table.createTag("after", table.snapshotManager().latestSnapshotId());
        Table auditLog = catalog.getTable(identifier("T$audit_log"));
        assertThat(read(auditLog, Pair.of(INCREMENTAL_BETWEEN, "before,after")))
                .containsExactlyInAnyOrder(
                        GenericRow.of(fromString("-D"), 2, 2),
                        GenericRow.of(fromString("+I"), 6, 6));

        Table diff =
                table.copy(Collections.singletonMap(INCREMENTAL_BETWEEN.key(), "before,after"));
        assertThatThrownBy(() -> diff.newReadBuilder().withBucket(0).newScan().plan())
                .isInstanceOf(InconsistentTagBucketException.class);

        // On scale-in, the moved file and its deletion vector are on the before side.
        catalog.alterTable(identifier, SchemaChange.setOption("bucket", "2"), false);
        table = (FileStoreTable) catalog.getTable(identifier);
        overwriteKeys(table, 0, 6);
        table.createTag("scaled_in", table.snapshotManager().latestSnapshotId());
        assertThat(
                        read(
                                catalog.getTable(identifier("T$audit_log")),
                                Pair.of(INCREMENTAL_BETWEEN, "after,scaled_in")))
                .isEmpty();
    }

    private void overwriteKeys(Table table, int... keys) throws Exception {
        BatchWriteBuilder builder = table.newBatchWriteBuilder().withOverwrite();
        try (BatchTableWrite write = builder.newWrite();
                BatchTableCommit commit = builder.newCommit()) {
            write.withIOManager(ioManager);
            for (int key : keys) {
                write.write(GenericRow.of(key, key));
            }
            commit.commit(write.prepareCommit());
        }
    }

    @Test
    public void testPostponeRescaleIncrementalDiff() throws Exception {
        Identifier identifier = identifier("T");
        Schema schema =
                Schema.newBuilder()
                        .column("pk", DataTypes.INT())
                        .column("v", DataTypes.INT())
                        .primaryKey("pk")
                        .option("bucket", String.valueOf(BucketMode.POSTPONE_BUCKET))
                        .option("bucket-function.type", "mod")
                        .build();
        catalog.createTable(identifier, schema, true);
        FileStoreTable table = (FileStoreTable) catalog.getTable(identifier);
        overwriteBuckets(table, 2, new int[][] {{0, 1}, {1, 1}, {2, 1}, {3, 1}});
        table.createTag("TAG1", 1);
        overwriteBuckets(table, 4, new int[][] {{0, 1}, {2, 1}, {3, 2}, {6, 1}});
        table.createTag("TAG2", 2);
        Table auditLog = catalog.getTable(identifier("T$audit_log"));
        Table diff = table.copy(Collections.singletonMap(INCREMENTAL_BETWEEN.key(), "TAG1,TAG2"));
        List<Split> splits = diff.newReadBuilder().newScan().plan().splits();
        assertThat(splits).hasSize(2);
        assertThat(splits)
                .allSatisfy(
                        split ->
                                assertThat(((IncrementalSplit) split).totalBuckets()).isEqualTo(2));
        // Key 2 changes buckets without changing value. Key 3 moves and is updated.
        assertThat(read(auditLog, Pair.of(INCREMENTAL_BETWEEN, "TAG1,TAG2")))
                .containsExactlyInAnyOrder(
                        GenericRow.of(fromString("-D"), 1, 1),
                        GenericRow.of(fromString("+I"), 3, 2),
                        GenericRow.of(fromString("+I"), 6, 1));

        overwriteBuckets(table, 2, new int[][] {{0, 1}, {2, 1}, {3, 2}, {6, 1}});
        assertThat(read(auditLog, Pair.of(INCREMENTAL_BETWEEN, "2,3"))).isEmpty();

        // Coprime counts require one group even if only a subset of buckets is populated.
        overwriteBuckets(table, 3, new int[][] {{0, 1}, {2, 1}, {3, 2}, {6, 1}});
        assertThat(read(auditLog, Pair.of(INCREMENTAL_BETWEEN, "3,4"))).isEmpty();
    }

    private void overwriteBuckets(FileStoreTable table, int buckets, int[][] rows)
            throws Exception {
        PostponeFixedBucketWriteBuilder builder =
                table.newPostponeFixedBucketWriteBuilder().withOverwrite(Collections.emptyMap());
        try (TableWriteImpl<?> write = builder.newWrite();
                BatchTableCommit commit = builder.newCommit()) {
            for (int[] row : rows) {
                write.writeAndReturn(GenericRow.of(row[0], row[1]), row[0] % buckets, buckets);
            }
            commit.commit(write.prepareCommit());
        }
    }

    @Test
    public void testPostponeBucketNumberChangedInLaterPartition() throws Exception {
        Identifier identifier = identifier("T");
        Schema schema =
                Schema.newBuilder()
                        .column("pt", DataTypes.INT())
                        .column("pk", DataTypes.INT())
                        .column("col1", DataTypes.INT())
                        .partitionKeys("pt")
                        .primaryKey("pk", "pt")
                        .option("bucket", String.valueOf(BucketMode.POSTPONE_BUCKET))
                        .build();
        catalog.createTable(identifier, schema, true);
        FileStoreTable table = (FileStoreTable) catalog.getTable(identifier);

        PostponeFixedBucketWriteBuilder builder = table.newPostponeFixedBucketWriteBuilder();
        try (TableWriteImpl<?> write = builder.newWrite();
                BatchTableCommit commit = builder.newCommit()) {
            write.writeAndReturn(GenericRow.of(2, 2, 2), 0, 1);
            write.writeAndReturn(GenericRow.of(1, 1, 1), 0, 1);
            commit.commit(write.prepareCommit());
        }
        table.createTag("TAG1", 1);

        builder = table.newPostponeFixedBucketWriteBuilder().withOverwrite(Collections.emptyMap());
        try (TableWriteImpl<?> write = builder.newWrite();
                BatchTableCommit commit = builder.newCommit()) {
            write.writeAndReturn(GenericRow.of(2, 2, 3), 0, 1);
            write.writeAndReturn(GenericRow.of(1, 1, 2), 0, 2);
            commit.commit(write.prepareCommit());
        }
        table.createTag("TAG2", 2);

        assertThat(read(table, Pair.of(INCREMENTAL_BETWEEN, "TAG1,TAG2")))
                .containsExactlyInAnyOrder(GenericRow.of(1, 1, 2), GenericRow.of(2, 2, 3));
        Table diff = table.copy(Collections.singletonMap(INCREMENTAL_BETWEEN.key(), "TAG1,TAG2"));
        assertThatThrownBy(() -> diff.newReadBuilder().withShard(0, 2).newScan().plan())
                .isInstanceOf(InconsistentTagBucketException.class);
    }

    @Test
    public void testMixedBucketShardPruning() throws Exception {
        Identifier identifier = identifier("T");
        Schema schema =
                Schema.newBuilder()
                        .column("pt", DataTypes.INT())
                        .column("pk", DataTypes.INT())
                        .column("col1", DataTypes.INT())
                        .partitionKeys("pt")
                        .primaryKey("pk", "pt")
                        .option("bucket", String.valueOf(BucketMode.POSTPONE_BUCKET))
                        .build();
        catalog.createTable(identifier, schema, true);
        FileStoreTable table = (FileStoreTable) catalog.getTable(identifier);

        PostponeFixedBucketWriteBuilder builder = table.newPostponeFixedBucketWriteBuilder();
        try (TableWriteImpl<?> write = builder.newWrite();
                BatchTableCommit commit = builder.newCommit()) {
            for (int count : new int[] {2, 4}) {
                for (int bucket = 0; bucket < count; bucket++) {
                    write.writeAndReturn(GenericRow.of(count, bucket, 1), bucket, count);
                }
            }
            commit.commit(write.prepareCommit());
        }
        Snapshot before = table.snapshotManager().latestSnapshot();
        try (TableWriteImpl<?> write = builder.newWrite();
                BatchTableCommit commit = builder.newCommit()) {
            write.writeAndReturn(GenericRow.of(2, 0, 2), 0, 2);
            write.writeAndReturn(GenericRow.of(4, 1, 3), 1, 4);
            commit.commit(write.prepareCommit());
        }
        Set<Integer> buckets = ConcurrentHashMap.newKeySet();
        TableScan.Plan plan =
                table.newSnapshotReader()
                        .withSnapshot(table.snapshotManager().latestSnapshot())
                        .withShard(0, 4)
                        .withManifestEntryFilter(
                                entry -> {
                                    buckets.add(entry.bucket());
                                    return true;
                                })
                        .readIncrementalDiff(before);
        assertThat(buckets).containsExactly(0);
        List<Integer> changes = new ArrayList<>();
        table.newReadBuilder()
                .newRead()
                .createReader(plan)
                .forEachRemaining(row -> changes.add(row.getInt(2)));
        assertThat(changes).containsExactly(2);
    }

    @Test
    public void testPostponeDifferentBucketNumbersForDifferentPartitions() throws Exception {
        Identifier identifier = identifier("T");
        Schema schema =
                Schema.newBuilder()
                        .column("pt", DataTypes.INT())
                        .column("pk", DataTypes.INT())
                        .column("col1", DataTypes.INT())
                        .partitionKeys("pt")
                        .primaryKey("pk", "pt")
                        .option("bucket", String.valueOf(BucketMode.POSTPONE_BUCKET))
                        .build();
        catalog.createTable(identifier, schema, true);
        FileStoreTable table = (FileStoreTable) catalog.getTable(identifier);

        PostponeFixedBucketWriteBuilder builder = table.newPostponeFixedBucketWriteBuilder();
        try (TableWriteImpl<?> write = builder.newWrite();
                BatchTableCommit commit = builder.newCommit()) {
            write.writeAndReturn(GenericRow.of(1, 1, 1), 0, 1);
            commit.commit(write.prepareCommit());
        }
        table.createTag("TAG1", 1);

        try (TableWriteImpl<?> write = builder.newWrite();
                BatchTableCommit commit = builder.newCommit()) {
            write.writeAndReturn(GenericRow.of(2, 1, 1), 1, 2);
            commit.commit(write.prepareCommit());
        }
        table.createTag("TAG2", 2);

        // test snapshot expiration won't affect tag diff query
        try (TableWriteImpl<?> write = builder.newWrite();
                BatchTableCommit commit = builder.newCommit()) {
            write.writeAndReturn(GenericRow.of(3, 1, 1), 0, 1);
            commit.commit(write.prepareCommit());
        }
        table.newExpireSnapshots()
                .config(ExpireConfig.builder().snapshotRetainMax(1).snapshotRetainMin(1).build())
                .expire();
        assertThat(table.snapshotManager().snapshotCount()).isEqualTo(1);

        assertThat(read(table, Pair.of(INCREMENTAL_BETWEEN, "TAG1,TAG2")))
                .containsExactly(GenericRow.of(2, 1, 1));
    }

    private static long utcMills(String timestamp) {
        return Timestamp.fromLocalDateTime(LocalDateTime.parse(timestamp)).getMillisecond();
    }
}
