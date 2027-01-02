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
import org.apache.paimon.catalog.FileSystemCatalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.DataFormatTestUtil;
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericMap;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalArray;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.variant.GenericVariant;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.schema.FileSystemSchemaManager;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaChange;
import org.apache.paimon.schema.SchemaManager;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.sink.StreamTableWrite;
import org.apache.paimon.table.sink.TableCommitImpl;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.InnerTableRead;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.table.source.snapshot.SnapshotReader;
import org.apache.paimon.table.system.FilesTable;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypeRoot;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowKind;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.LazyField;

import org.apache.paimon.shade.guava30.com.google.common.collect.ImmutableList;
import org.apache.paimon.shade.guava30.com.google.common.collect.ImmutableMap;
import org.apache.paimon.shade.guava30.com.google.common.collect.Lists;
import org.apache.paimon.shade.guava30.com.google.common.collect.Maps;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Consumer;

import static org.apache.paimon.CoreOptions.AGG_FUNCTION;
import static org.apache.paimon.CoreOptions.DISTINCT;
import static org.apache.paimon.CoreOptions.FIELDS_PREFIX;
import static org.apache.paimon.CoreOptions.IGNORE_RETRACT;
import static org.apache.paimon.CoreOptions.NESTED_KEY;
import static org.apache.paimon.CoreOptions.SEQUENCE_FIELD;
import static org.apache.paimon.mergetree.compact.PartialUpdateMergeFunction.SEQUENCE_GROUP;
import static org.apache.paimon.table.SpecialFields.KEY_FIELD_PREFIX;
import static org.apache.paimon.table.SpecialFields.SYSTEM_FIELD_NAMES;
import static org.apache.paimon.testutils.assertj.PaimonAssertions.anyCauseMatches;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Test for schema evolution. */
public class SchemaEvolutionTest {

    @TempDir java.nio.file.Path tempDir;

    private Path tablePath;
    private Identifier identifier;
    private SchemaManager schemaManager;
    private String commitUser;

    @BeforeEach
    public void beforeEach() {
        tablePath = new Path(tempDir.toUri());
        identifier = SchemaManager.identifierFromPath(tablePath.toString(), true);
        schemaManager = new FileSystemSchemaManager(LocalFileIO.create(), tablePath);
        commitUser = UUID.randomUUID().toString();
    }

    @ParameterizedTest
    @CsvSource({"nested_update, seq", "nested_partial_update, seq", "nested_update, k"})
    public void testNestedArrayAfterSchemaEvolution(String function, String key) throws Exception {
        DataType source = DataTypes.ARRAY(DataTypes.INT());
        RowType item =
                DataTypes.ROW(
                        new DataField(2, "k", DataTypes.INT()),
                        new DataField(3, "seq", source),
                        new DataField(4, "payload", source));
        Schema.Builder schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("items", DataTypes.ARRAY(item))
                        .primaryKey("id")
                        .option("bucket", "1")
                        .option("write-only", "true")
                        .option("merge-engine", "aggregation")
                        .option("fields.items.aggregate-function", function)
                        .option("fields.items.nested-key", key);
        if (key.equals("k")) {
            schema.option("fields.items.nested-sequence-field", "seq");
        }
        schemaManager.createTable(schema.build());
        for (int i = 0; i < 2; i++) {
            // Read the two files through separate schema mappings.
            if (i == 1) {
                schemaManager.commitChanges(SchemaChange.updateComment("v1"));
            }
            FileStoreTable table = FileStoreTableFactory.create(LocalFileIO.create(), tablePath);
            try (StreamTableWrite write = table.newWrite(commitUser);
                    TableCommitImpl commit = table.newCommit(commitUser)) {
                GenericArray value = new GenericArray(new int[] {i == 0 ? 129 : 121});
                GenericRow element = GenericRow.of(7, value, value);
                write.write(GenericRow.of(1, new GenericArray(new Object[] {element})));
                commit.commit(i, write.prepareCommit(true, i));
            }
        }
        DataType target = DataTypes.VARCHAR(3);
        schemaManager.commitChanges(
                SchemaChange.updateColumnType(
                        new String[] {"items", "element", "seq"}, target, true),
                SchemaChange.updateColumnType(
                        new String[] {"items", "element", "payload"}, target, true));
        FileStoreTable evolved = FileStoreTableFactory.create(LocalFileIO.create(), tablePath);
        List<String> values = new ArrayList<>();
        forEachRemaining(
                evolved,
                null,
                row -> {
                    InternalArray items = row.getArray(1);
                    for (int i = 0; i < items.size(); i++) {
                        InternalRow element = items.getRow(i, 3);
                        values.add(element.getString(1) + "/" + element.getString(2));
                    }
                });
        if (key.equals("seq")) {
            assertThat(values).containsExactlyInAnyOrder("[129]/[12", "[121]/[12");
        } else {
            assertThat(values).containsExactly("[129]/[12");
        }
    }

    @Test
    public void testArraySequenceAfterSchemaEvolution() throws Exception {
        DataType source = DataTypes.ARRAY(DataTypes.INT());
        schemaManager.createTable(
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("seq", source)
                        .column("payload", source)
                        .primaryKey("id")
                        .option("sequence.field", "seq")
                        .option("bucket", "1")
                        .option("write-only", "true")
                        .build());
        FileStoreTable table = FileStoreTableFactory.create(LocalFileIO.create(), tablePath);
        // A late delete must still sort before the insert when the old files are read.
        for (int i = 0; i < 2; i++) {
            try (StreamTableWrite write = table.newWrite(commitUser);
                    TableCommitImpl commit = table.newCommit(commitUser)) {
                GenericArray value = new GenericArray(new int[] {i == 0 ? 129 : 121});
                write.write(
                        GenericRow.ofKind(
                                i == 0 ? RowKind.INSERT : RowKind.DELETE, 1, value, value));
                commit.commit(i, write.prepareCommit(true, i));
            }
        }

        DataType target = DataTypes.VARCHAR(3);
        schemaManager.commitChanges(
                SchemaChange.updateColumnType("seq", target),
                SchemaChange.updateColumnType("payload", target));
        table = FileStoreTableFactory.create(LocalFileIO.create(), tablePath);
        ReadBuilder read = table.newReadBuilder();
        List<String> rows = new ArrayList<>();
        read.newRead()
                .createReader(read.newScan().plan())
                .forEachRemaining(row -> rows.add(row.getString(1) + "/" + row.getString(2)));
        assertThat(rows).containsExactly("[129]/[12");
    }

    @ParameterizedTest
    @CsvSource({"nested_update, seq", "nested_partial_update, seq", "nested_update, k"})
    public void testNestedTimeAfterSchemaEvolution(String function, String key) throws Exception {
        DataType source = DataTypes.TIME(3);
        RowType item =
                DataTypes.ROW(
                        new DataField(2, "k", DataTypes.INT()),
                        new DataField(3, "seq", source),
                        new DataField(4, "payload", source));
        Schema.Builder schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("items", DataTypes.ARRAY(item))
                        .primaryKey("id")
                        .option("bucket", "1")
                        .option("write-only", "true")
                        .option("merge-engine", "aggregation")
                        .option("fields.items.aggregate-function", function)
                        .option("fields.items.nested-key", key);
        if (key.equals("k")) {
            schema.option("fields.items.nested-sequence-field", "seq");
        }
        schemaManager.createTable(schema.build());
        for (int i = 0; i < 2; i++) {
            // Read the two files through separate schema mappings.
            if (i == 1) {
                schemaManager.commitChanges(SchemaChange.updateComment("v1"));
            }
            FileStoreTable table = FileStoreTableFactory.create(LocalFileIO.create(), tablePath);
            try (StreamTableWrite write = table.newWrite(commitUser);
                    TableCommitImpl commit = table.newCommit(commitUser)) {
                int value = i == 0 ? 45_296_987 : 45_296_111;
                GenericRow element = GenericRow.of(7, value, value);
                write.write(GenericRow.of(1, new GenericArray(new Object[] {element})));
                commit.commit(i, write.prepareCommit(true, i));
            }
        }
        DataType target = DataTypes.TIMESTAMP(0);
        schemaManager.commitChanges(
                SchemaChange.updateColumnType(
                        new String[] {"items", "element", "seq"}, target, true),
                SchemaChange.updateColumnType(
                        new String[] {"items", "element", "payload"}, target, true));
        FileStoreTable evolved = FileStoreTableFactory.create(LocalFileIO.create(), tablePath);
        List<String> values = new ArrayList<>();
        forEachRemaining(
                evolved,
                null,
                row -> {
                    InternalArray items = row.getArray(1);
                    for (int i = 0; i < items.size(); i++) {
                        InternalRow element = items.getRow(i, 3);
                        values.add(
                                element.getTimestamp(1, 0).getMillisecond()
                                        + "/"
                                        + element.getTimestamp(2, 0).getMillisecond());
                    }
                });
        if (key.equals("seq")) {
            assertThat(values).containsExactlyInAnyOrder("45296987/45296000", "45296111/45296000");
        } else {
            assertThat(values).containsExactly("45296987/45296000");
        }
    }

    @Test
    public void testMapTimeAfterSchemaEvolution() throws Exception {
        RowType value =
                DataTypes.ROW(
                        new DataField(2, "payload", DataTypes.TIME(3)),
                        new DataField(3, "ts", DataTypes.TIME(3)));
        schemaManager.createTable(
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("items", DataTypes.MAP(DataTypes.INT(), value))
                        .primaryKey("id")
                        .option("bucket", "1")
                        .option("write-only", "true")
                        .option("merge-engine", "aggregation")
                        .option("fields.default-aggregate-function", "merge_map_with_keytime")
                        .build());
        for (int i = 0; i < 2; i++) {
            if (i == 1) {
                schemaManager.commitChanges(SchemaChange.updateComment("v1"));
            }
            FileStoreTable table = FileStoreTableFactory.create(LocalFileIO.create(), tablePath);
            try (StreamTableWrite write = table.newWrite(commitUser);
                    TableCommitImpl commit = table.newCommit(commitUser)) {
                int time = i == 0 ? 45_296_111 : 45_296_987;
                write.write(
                        GenericRow.of(
                                1,
                                new GenericMap(
                                        Collections.singletonMap(7, GenericRow.of(time, time)))));
                commit.commit(i, write.prepareCommit(true, i));
            }
        }
        DataType target = DataTypes.TIMESTAMP(0);
        schemaManager.commitChanges(
                SchemaChange.updateColumnType(new String[] {"items", "value", "ts"}, target, true),
                SchemaChange.updateColumnType(
                        new String[] {"items", "value", "payload"}, target, true));
        FileStoreTable evolved = FileStoreTableFactory.create(LocalFileIO.create(), tablePath);
        List<Long> values = new ArrayList<>();
        forEachRemaining(
                evolved,
                null,
                row -> {
                    InternalRow item = row.getMap(1).valueArray().getRow(0, 2);
                    values.add(item.getTimestamp(1, 0).getMillisecond());
                    values.add(item.getTimestamp(0, 0).getMillisecond());
                });
        assertThat(values).containsExactly(45_296_987L, 45_296_000L);
    }

    @Test
    public void testTimeSequenceAfterSchemaEvolution() throws Exception {
        DataType source = DataTypes.TIME(3);
        schemaManager.createTable(
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("seq", source)
                        .column("payload", source)
                        .primaryKey("id")
                        .option("sequence.field", "seq")
                        .option("metadata.stats-mode", "full")
                        .option("bucket", "1")
                        .option("write-only", "true")
                        .build());
        FileStoreTable table = FileStoreTableFactory.create(LocalFileIO.create(), tablePath);
        // A late delete must still sort before the insert when the old files are read.
        for (int i = 0; i < 2; i++) {
            try (StreamTableWrite write = table.newWrite(commitUser);
                    TableCommitImpl commit = table.newCommit(commitUser)) {
                int value = i == 0 ? 45_296_987 : 45_296_111;
                write.write(
                        GenericRow.ofKind(
                                i == 0 ? RowKind.INSERT : RowKind.DELETE, 1, value, value));
                commit.commit(i, write.prepareCommit(true, i));
            }
        }

        DataType target = DataTypes.TIMESTAMP(0);
        schemaManager.commitChanges(
                SchemaChange.updateColumnType("seq", target),
                SchemaChange.updateColumnType("payload", target));
        table = FileStoreTableFactory.create(LocalFileIO.create(), tablePath);
        ReadBuilder read = table.newReadBuilder();
        List<String> rows = new ArrayList<>();
        read.newRead()
                .createReader(read.newScan().plan())
                .forEachRemaining(
                        row ->
                                rows.add(
                                        row.getTimestamp(1, 0).getMillisecond()
                                                + "/"
                                                + row.getTimestamp(2, 0).getMillisecond()));
        assertThat(rows).containsExactly("45296987/45296000");

        // Both files have a single row. Their bounds must use the same casts as the reader.
        ReadBuilder files = new FilesTable(table).newReadBuilder();
        List<String> bounds = new ArrayList<>();
        files.newRead()
                .createReader(files.newScan().plan())
                .forEachRemaining(
                        row -> {
                            assertThat(row.getString(11)).isEqualTo(row.getString(12));
                            bounds.add(row.getString(11).toString());
                        });
        assertThat(bounds)
                .containsExactlyInAnyOrder(
                        "{id=1, payload=1970-01-01T12:34:56, seq=1970-01-01T12:34:56.987}",
                        "{id=1, payload=1970-01-01T12:34:56, seq=1970-01-01T12:34:56.111}");
    }

    @Test
    public void testTimeToTimestampPrecisionOnRead() throws Exception {
        schemaManager.createTable(
                Schema.newBuilder()
                        .column("t", DataTypes.TIME(3))
                        .option("file.format", "parquet")
                        .option("bucket", "-1")
                        .build());
        FileStoreTable table = FileStoreTableFactory.create(LocalFileIO.create(), tablePath);
        try (StreamTableWrite write = table.newWrite(commitUser);
                TableCommitImpl commit = table.newCommit(commitUser)) {
            write.write(GenericRow.of(45_296_987));
            commit.commit(0, write.prepareCommit(true, 0));
        }

        schemaManager.commitChanges(SchemaChange.updateColumnType("t", DataTypes.TIMESTAMP(0)));
        table = FileStoreTableFactory.create(LocalFileIO.create(), tablePath);
        assertThat(table.rowType().getTypeAt(0)).isEqualTo(DataTypes.TIMESTAMP(0));
        ReadBuilder read = table.newReadBuilder();
        List<Long> values = new ArrayList<>();
        read.newRead()
                .createReader(read.newScan().plan())
                .forEachRemaining(row -> values.add(row.getTimestamp(0, 0).getMillisecond()));
        assertThat(values).containsExactly(45_296_000L);
    }

    @Test
    public void testInWithNullAfterIntegerWidening() throws Exception {
        schemaManager.createTable(
                new Schema(
                        RowType.of(DataTypes.INT()).getFields(),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        new HashMap<>(),
                        ""));
        FileStoreTable table = FileStoreTableFactory.create(LocalFileIO.create(), tablePath);
        try (StreamTableWrite write = table.newWrite(commitUser);
                TableCommitImpl commit = table.newCommit(commitUser)) {
            write.write(GenericRow.of(1));
            write.write(GenericRow.of(2));
            write.write(GenericRow.of(3));
            write.write(GenericRow.of((Object) null));
            commit.commit(0, write.prepareCommit(true, 0));
        }

        schemaManager.commitChanges(SchemaChange.updateColumnType("f0", DataTypes.BIGINT()));
        table = FileStoreTableFactory.create(LocalFileIO.create(), tablePath);
        PredicateBuilder builder = new PredicateBuilder(table.rowType());
        ReadBuilder readBuilder =
                table.newReadBuilder().withFilter(builder.in(0, Arrays.asList(1L, null, 3L)));
        List<Long> values = new ArrayList<>();
        readBuilder
                .newRead()
                .executeFilter()
                .createReader(readBuilder.newScan().plan())
                .forEachRemaining(row -> values.add(row.getLong(0)));
        assertThat(values).containsExactlyInAnyOrder(1L, 3L);
    }

    @Test
    public void testAddField() throws Exception {
        Schema schema =
                new Schema(
                        RowType.of(DataTypes.INT(), DataTypes.BIGINT()).getFields(),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        new HashMap<>(),
                        "");
        schemaManager.createTable(schema);

        FileStoreTable table = FileStoreTableFactory.create(LocalFileIO.create(), tablePath);

        StreamTableWrite write = table.newWrite(commitUser);
        write.write(GenericRow.of(1, 1L));
        write.write(GenericRow.of(2, 2L));
        TableCommitImpl commit = table.newCommit(commitUser);
        commit.commit(0, write.prepareCommit(true, 0));
        write.close();
        commit.close();

        schemaManager.commitChanges(
                Collections.singletonList(SchemaChange.addColumn("f3", DataTypes.BIGINT())));
        table = FileStoreTableFactory.create(LocalFileIO.create(), tablePath);

        write = table.newWrite(commitUser);
        write.write(GenericRow.of(3, 3L, 3L));
        write.write(GenericRow.of(4, 4L, 4L));
        commit = table.newCommit(commitUser);
        commit.commit(1, write.prepareCommit(true, 1));
        write.close();
        commit.close();

        // read all
        List<String> rows = readRecords(table, null);
        assertThat(rows)
                .containsExactlyInAnyOrder("1, 1, NULL", "2, 2, NULL", "3, 3, 3", "4, 4, 4");

        PredicateBuilder builder = new PredicateBuilder(table.schema().logicalRowType());

        // read where f0 = 1 (filter on old field)
        rows = readRecords(table, builder.equal(0, 1));
        assertThat(rows).containsExactlyInAnyOrder("1, 1, NULL", "2, 2, NULL");

        // read where f3 is null (filter on new field)
        rows = readRecords(table, builder.isNull(2));
        assertThat(rows).containsExactlyInAnyOrder("1, 1, NULL", "2, 2, NULL");

        // read where f3 = 3 (filter on new field)
        rows = readRecords(table, builder.equal(2, 3L));
        assertThat(rows).containsExactlyInAnyOrder("3, 3, 3", "4, 4, 4");

        // test add not null field
        assertThatThrownBy(
                        () ->
                                schemaManager.commitChanges(
                                        Collections.singletonList(
                                                SchemaChange.addColumn(
                                                        "f4",
                                                        DataTypes.INT().copy(false),
                                                        null,
                                                        null))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage(
                        String.format(
                                "Column %s cannot specify NOT NULL in the %s table.",
                                "f4", identifier.getFullName()));
    }

    @Test
    public void testAddVariantFieldWithShredding() throws Exception {
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.FILE_FORMAT.key(), CoreOptions.FILE_FORMAT_PARQUET);
        options.put(CoreOptions.VARIANT_INFER_SHREDDING_SCHEMA.key(), "true");
        schemaManager.createTable(
                new Schema(
                        RowType.of(DataTypes.INT()).getFields(),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        options,
                        ""));

        FileStoreTable table = FileStoreTableFactory.create(LocalFileIO.create(), tablePath);

        StreamTableWrite write = table.newWrite(commitUser);
        write.write(GenericRow.of(1));
        TableCommitImpl commit = table.newCommit(commitUser);
        commit.commit(0, write.prepareCommit(true, 0));
        write.close();
        commit.close();

        schemaManager.commitChanges(
                Collections.singletonList(SchemaChange.addColumn("payload", DataTypes.VARIANT())));
        table = FileStoreTableFactory.create(LocalFileIO.create(), tablePath);

        write = table.newWrite(commitUser);
        write.write(GenericRow.of(2, GenericVariant.fromJson("{\"age\":30,\"name\":\"Alice\"}")));
        commit = table.newCommit(commitUser);
        commit.commit(1, write.prepareCommit(true, 1));
        write.close();
        commit.close();

        Map<Integer, String> actual = new HashMap<>();
        forEachRemaining(
                table,
                null,
                row ->
                        actual.put(
                                row.getInt(0),
                                row.isNullAt(1) ? null : row.getVariant(1).toJson()));

        assertThat(actual)
                .containsEntry(1, null)
                .containsEntry(2, "{\"age\":30,\"name\":\"Alice\"}");
    }

    @Test
    public void testAddDuplicateField() throws Exception {
        final String columnName = "f3";
        Schema schema =
                new Schema(
                        RowType.of(DataTypes.INT(), DataTypes.BIGINT()).getFields(),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        new HashMap<>(),
                        "");
        schemaManager.createTable(schema);
        schemaManager.commitChanges(
                Collections.singletonList(SchemaChange.addColumn(columnName, DataTypes.BIGINT())));
        assertThatThrownBy(
                        () ->
                                schemaManager.commitChanges(
                                        Collections.singletonList(
                                                SchemaChange.addColumn(
                                                        columnName, DataTypes.FLOAT()))))
                .isInstanceOf(Catalog.ColumnAlreadyExistException.class)
                .hasMessage(
                        "Column %s already exists in the %s table.",
                        columnName, identifier.getFullName());
    }

    @Test
    public void testAddBlobColumnViaCommentDirective() throws Exception {
        // create table with one pre-existing BLOB column registered in blob-field, so we can
        // also verify that ADD COLUMN appends to (rather than overwrites) the existing value.
        Map<String, String> options = blobEnabledOptions();
        options.put(CoreOptions.BLOB_FIELD.key(), "existing_col");
        schemaManager.createTable(
                new Schema(
                        RowType.of(
                                        new DataField[] {
                                            new DataField(0, "k", DataTypes.INT()),
                                            new DataField(
                                                    1, "existing_col", DataTypes.BLOB().copy(true))
                                        })
                                .getFields(),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        options,
                        ""));

        // bare directive — no user comment, appended to existing blob-field value.
        // directive + user comment, SDK caller passes a BlobType directly (allowed when
        // accompanied by a directive so the storage mode is explicit).
        schemaManager.commitChanges(
                ImmutableList.of(
                        SchemaChange.addColumn("picture", DataTypes.BYTES(), "__BLOB_FIELD", null),
                        SchemaChange.addColumn(
                                "desc_col",
                                DataTypes.BLOB(),
                                "__BLOB_DESCRIPTOR_FIELD; descriptor comment",
                                null)));

        TableSchema latest = schemaManager.latest().get();

        DataField picture =
                latest.fields().stream().filter(f -> f.name().equals("picture")).findFirst().get();
        assertThat(picture.type().getTypeRoot()).isEqualTo(DataTypeRoot.BLOB);
        assertThat(picture.description()).isNull();

        DataField desc =
                latest.fields().stream().filter(f -> f.name().equals("desc_col")).findFirst().get();
        assertThat(desc.type().getTypeRoot()).isEqualTo(DataTypeRoot.BLOB);
        assertThat(desc.description()).isEqualTo("descriptor comment");

        assertThat(latest.options().get(CoreOptions.BLOB_FIELD.key()))
                .isEqualTo("existing_col,picture");
        assertThat(latest.options().get(CoreOptions.BLOB_DESCRIPTOR_FIELD.key()))
                .isEqualTo("desc_col");
    }

    @Test
    public void testAddBlobColumnErrors() throws Exception {
        schemaManager.createTable(
                new Schema(
                        RowType.of(
                                        new DataField[] {
                                            new DataField(0, "k", DataTypes.INT()),
                                            new DataField(
                                                    1,
                                                    "nested",
                                                    DataTypes.ROW(
                                                            new DataField(2, "a", DataTypes.INT())))
                                        })
                                .getFields(),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        new HashMap<>(),
                        ""));

        // non-BYTES/BINARY type rejected.
        assertThatThrownBy(
                        () ->
                                schemaManager.commitChanges(
                                        Collections.singletonList(
                                                SchemaChange.addColumn(
                                                        "bad",
                                                        DataTypes.INT(),
                                                        "__BLOB_FIELD",
                                                        null))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(
                        "must be of BYTES, BINARY, BLOB, ARRAY<BYTES>, ARRAY<BINARY> or ARRAY<BLOB> type");

        // nested column rejected.
        assertThatThrownBy(
                        () ->
                                schemaManager.commitChanges(
                                        Collections.singletonList(
                                                SchemaChange.addColumn(
                                                        new String[] {"nested", "blob"},
                                                        DataTypes.BYTES(),
                                                        "__BLOB_FIELD",
                                                        null))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("nested column");

        // SET OPTION on blob-field is rejected (the option is @Immutable).
        TableSchema oldSchema = schemaManager.latest().get();
        LazyField<Boolean> hasSnapshots = new LazyField<>(() -> true);
        LazyField<Identifier> lazyId = new LazyField<>(() -> identifier);
        assertThatThrownBy(
                        () ->
                                SchemaManager.generateTableSchema(
                                        oldSchema,
                                        Collections.singletonList(
                                                SchemaChange.setOption(
                                                        CoreOptions.BLOB_FIELD.key(), "k")),
                                        hasSnapshots,
                                        lazyId))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining(CoreOptions.BLOB_FIELD.key());
    }

    @Test
    public void testDropColumnCleansOptions() throws Exception {
        Map<String, String> options = blobEnabledOptions();
        options.put(CoreOptions.VECTOR_FILE_FORMAT.key(), "json");
        schemaManager.createTable(
                new Schema(
                        RowType.of(
                                        new DataField[] {
                                            new DataField(0, "k", DataTypes.INT()),
                                            new DataField(
                                                    1, "pic", DataTypes.BYTES(), "__BLOB_FIELD"),
                                            new DataField(
                                                    2,
                                                    "emb",
                                                    DataTypes.ARRAY(DataTypes.FLOAT()),
                                                    "__VECTOR_FIELD;64")
                                        })
                                .getFields(),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        options,
                        ""));

        TableSchema before = schemaManager.latest().get();
        assertThat(before.options().get(CoreOptions.BLOB_FIELD.key())).isEqualTo("pic");
        assertThat(before.options().get(CoreOptions.VECTOR_FIELD.key())).isEqualTo("emb");

        schemaManager.commitChanges(Collections.singletonList(SchemaChange.dropColumn("pic")));
        TableSchema afterPic = schemaManager.latest().get();
        assertThat(afterPic.options()).doesNotContainKey(CoreOptions.BLOB_FIELD.key());
        assertThat(afterPic.options().get(CoreOptions.VECTOR_FIELD.key())).isEqualTo("emb");

        schemaManager.commitChanges(Collections.singletonList(SchemaChange.dropColumn("emb")));
        TableSchema afterEmb = schemaManager.latest().get();
        assertThat(afterEmb.options()).doesNotContainKey(CoreOptions.VECTOR_FIELD.key());
    }

    @Test
    public void testUpdateColumnTypeOnBlobIsRejected() throws Exception {
        Map<String, String> options = blobEnabledOptions();
        options.put(CoreOptions.BLOB_FIELD.key(), "pic");
        schemaManager.createTable(
                new Schema(
                        RowType.of(
                                        new DataField[] {
                                            new DataField(0, "k", DataTypes.INT()),
                                            new DataField(1, "pic", DataTypes.BLOB().copy(true)),
                                            new DataField(2, "raw", DataTypes.BYTES())
                                        })
                                .getFields(),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        options,
                        ""));

        // BLOB -> BYTES rejected.
        assertThatThrownBy(
                        () ->
                                schemaManager.commitChanges(
                                        Collections.singletonList(
                                                SchemaChange.updateColumnType(
                                                        "pic", DataTypes.BYTES()))))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("BLOB");

        // BYTES -> BLOB rejected (must be added via ADD COLUMN directive instead).
        assertThatThrownBy(
                        () ->
                                schemaManager.commitChanges(
                                        Collections.singletonList(
                                                SchemaChange.updateColumnType(
                                                        "raw", DataTypes.BLOB()))))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("BLOB");
    }

    @Test
    public void testAddBlobViewColumnViaCommentDirective() throws Exception {
        Map<String, String> options = blobEnabledOptions();
        schemaManager.createTable(
                new Schema(
                        RowType.of(
                                        new DataField[] {
                                            new DataField(0, "k", DataTypes.INT()),
                                        })
                                .getFields(),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        options,
                        ""));

        schemaManager.commitChanges(
                Collections.singletonList(
                        SchemaChange.addColumn(
                                "view_col",
                                DataTypes.BYTES(),
                                "__BLOB_VIEW_FIELD; view comment",
                                null)));

        TableSchema latest = schemaManager.latest().get();
        DataField viewCol =
                latest.fields().stream().filter(f -> f.name().equals("view_col")).findFirst().get();
        assertThat(viewCol.type().getTypeRoot()).isEqualTo(DataTypeRoot.BLOB);
        assertThat(viewCol.description()).isEqualTo("view comment");
        assertThat(latest.options().get(CoreOptions.BLOB_VIEW_FIELD.key())).isEqualTo("view_col");
    }

    @Test
    public void testAddVectorColumnViaCommentDirective() throws Exception {
        Map<String, String> options = blobEnabledOptions();
        options.put(CoreOptions.VECTOR_FILE_FORMAT.key(), "json");
        schemaManager.createTable(
                new Schema(
                        RowType.of(
                                        new DataField[] {
                                            new DataField(0, "k", DataTypes.INT()),
                                        })
                                .getFields(),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        options,
                        ""));

        schemaManager.commitChanges(
                Collections.singletonList(
                        SchemaChange.addColumn(
                                "embedding",
                                DataTypes.ARRAY(DataTypes.FLOAT()),
                                "__VECTOR_FIELD;128; embedding vector",
                                null)));

        TableSchema latest = schemaManager.latest().get();
        DataField embedding =
                latest.fields().stream()
                        .filter(f -> f.name().equals("embedding"))
                        .findFirst()
                        .get();
        assertThat(embedding.type().getTypeRoot()).isEqualTo(DataTypeRoot.VECTOR);
        assertThat(embedding.description()).isEqualTo("embedding vector");
        assertThat(latest.options().get(CoreOptions.VECTOR_FIELD.key())).isEqualTo("embedding");
    }

    @Test
    public void testAddVectorColumnErrors() throws Exception {
        schemaManager.createTable(
                new Schema(
                        RowType.of(
                                        new DataField[] {
                                            new DataField(0, "k", DataTypes.INT()),
                                        })
                                .getFields(),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        new HashMap<>(),
                        ""));

        // non-ARRAY type rejected for vector directive
        assertThatThrownBy(
                        () ->
                                schemaManager.commitChanges(
                                        Collections.singletonList(
                                                SchemaChange.addColumn(
                                                        "bad",
                                                        DataTypes.INT(),
                                                        "__VECTOR_FIELD;128",
                                                        null))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("must be of ARRAY type");
    }

    @Test
    public void testCreateTableWithCommentDirectives() throws Exception {
        Map<String, String> options = blobEnabledOptions();
        options.put(CoreOptions.BLOB_FIELD.key(), "pic");
        options.put(CoreOptions.VECTOR_FILE_FORMAT.key(), "json");
        schemaManager.createTable(
                new Schema(
                        RowType.of(
                                        new DataField[] {
                                            new DataField(0, "k", DataTypes.INT()),
                                            new DataField(
                                                    1,
                                                    "pic",
                                                    DataTypes.BYTES(),
                                                    "__BLOB_FIELD; picture"),
                                            new DataField(
                                                    2,
                                                    "view_col",
                                                    DataTypes.BYTES(),
                                                    "__BLOB_VIEW_FIELD; view field"),
                                            new DataField(
                                                    3,
                                                    "embedding",
                                                    DataTypes.ARRAY(DataTypes.FLOAT()),
                                                    "__VECTOR_FIELD;64; my embedding")
                                        })
                                .getFields(),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        options,
                        ""));

        TableSchema latest = schemaManager.latest().get();

        DataField pic =
                latest.fields().stream().filter(f -> f.name().equals("pic")).findFirst().get();
        assertThat(pic.type().getTypeRoot()).isEqualTo(DataTypeRoot.BLOB);
        assertThat(pic.description()).isEqualTo("picture");

        DataField viewCol =
                latest.fields().stream().filter(f -> f.name().equals("view_col")).findFirst().get();
        assertThat(viewCol.type().getTypeRoot()).isEqualTo(DataTypeRoot.BLOB);
        assertThat(viewCol.description()).isEqualTo("view field");

        DataField embedding =
                latest.fields().stream()
                        .filter(f -> f.name().equals("embedding"))
                        .findFirst()
                        .get();
        assertThat(embedding.type().getTypeRoot()).isEqualTo(DataTypeRoot.VECTOR);
        assertThat(embedding.description()).isEqualTo("my embedding");

        assertThat(latest.options().get(CoreOptions.BLOB_FIELD.key())).isEqualTo("pic");
        assertThat(latest.options().get(CoreOptions.BLOB_VIEW_FIELD.key())).isEqualTo("view_col");
        assertThat(latest.options().get(CoreOptions.VECTOR_FIELD.key())).isEqualTo("embedding");
    }

    @Test
    public void testUpdateColumnCommentRejectsDirectives() throws Exception {
        schemaManager.createTable(
                Schema.newBuilder().column("pic", DataTypes.BYTES(), "original comment").build());

        for (String directive :
                Arrays.asList(
                        "__BLOB_FIELD",
                        "__BLOB_DESCRIPTOR_FIELD",
                        "__BLOB_VIEW_FIELD",
                        "__VECTOR_FIELD;64")) {
            assertThatThrownBy(
                            () ->
                                    schemaManager.commitChanges(
                                            SchemaChange.updateColumnComment("pic", directive)))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining(
                            "Should not alter existing field's type through column directives");
        }

        TableSchema latest = schemaManager.latest().get();
        assertThat(latest.fields().get(0).type()).isEqualTo(DataTypes.BYTES());
        assertThat(latest.fields().get(0).description()).isEqualTo("original comment");
        assertThat(latest.options())
                .doesNotContainKeys(
                        CoreOptions.BLOB_FIELD.key(),
                        CoreOptions.BLOB_DESCRIPTOR_FIELD.key(),
                        CoreOptions.BLOB_VIEW_FIELD.key(),
                        CoreOptions.VECTOR_FIELD.key());
    }

    private static Map<String, String> blobEnabledOptions() {
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true");
        options.put(CoreOptions.ROW_TRACKING_ENABLED.key(), "true");
        options.put(CoreOptions.BUCKET.key(), "-1");
        return options;
    }

    @Test
    public void testUpdateFieldType() throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("f0", DataTypes.INT(), "f0 field")
                        .column("f1", DataTypes.BIGINT())
                        .build();
        schemaManager.createTable(schema);

        TableSchema tableSchema =
                schemaManager.commitChanges(
                        Collections.singletonList(
                                SchemaChange.updateColumnType("f0", DataTypes.BIGINT())));
        assertThat(tableSchema.fields().get(0).type()).isEqualTo(DataTypes.BIGINT());
        assertThat(tableSchema.fields().get(0).description()).isEqualTo("f0 field");

        schemaManager.commitChanges(
                Collections.singletonList(
                        SchemaChange.setOption("disable-explicit-type-casting", "true")));
        assertThatThrownBy(
                        () ->
                                schemaManager.commitChanges(
                                        Collections.singletonList(
                                                SchemaChange.updateColumnType(
                                                        "f0", DataTypes.STRING()))))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage(
                        "Column type f0[BIGINT] cannot be converted to STRING without losing information.");
        schemaManager.commitChanges(
                Collections.singletonList(
                        SchemaChange.setOption("disable-explicit-type-casting", "false")));
        // bigint to string
        tableSchema =
                schemaManager.commitChanges(
                        Collections.singletonList(
                                SchemaChange.updateColumnType("f0", DataTypes.STRING())));
        assertThat(tableSchema.fields().get(0).type()).isEqualTo(DataTypes.STRING());
    }

    @Test
    public void testUpdatePrimaryKeyType() throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("k", DataTypes.INT())
                        .column("v", DataTypes.BIGINT())
                        .primaryKey("k")
                        .build();
        schemaManager.createTable(schema);

        List<SchemaChange> changes =
                Collections.singletonList(SchemaChange.updateColumnType("k", DataTypes.STRING()));
        assertThatThrownBy(() -> schemaManager.commitChanges(changes))
                .hasMessageContaining("Cannot update primary key");
    }

    @Test
    public void testUpdateColumnNullability() throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("f0", DataTypes.INT())
                        .column("f1", DataTypes.BIGINT())
                        .build();
        schemaManager.createTable(schema);

        // nullable -> NOT NULL (disabled by default)
        assertThatThrownBy(
                        () ->
                                schemaManager.commitChanges(
                                        Collections.singletonList(
                                                SchemaChange.updateColumnNullability("f0", false))))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("nullable to non nullable");

        // enable null-to-not-null
        schemaManager.commitChanges(
                Collections.singletonList(
                        SchemaChange.setOption(
                                CoreOptions.DISABLE_ALTER_COLUMN_NULL_TO_NOT_NULL.key(), "false")));

        // nullable -> NOT NULL
        TableSchema tableSchema =
                schemaManager.commitChanges(
                        Collections.singletonList(
                                SchemaChange.updateColumnNullability("f0", false)));
        assertThat(tableSchema.fields().get(0).type().isNullable()).isFalse();

        // NOT NULL -> nullable
        tableSchema =
                schemaManager.commitChanges(
                        Collections.singletonList(
                                SchemaChange.updateColumnNullability("f0", true)));
        assertThat(tableSchema.fields().get(0).type().isNullable()).isTrue();
    }

    @Test
    public void testUpdatePrimaryKeyNullability() throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("k", DataTypes.INT())
                        .column("v", DataTypes.BIGINT())
                        .primaryKey("k")
                        .build();
        schemaManager.createTable(schema);

        List<SchemaChange> changes =
                Collections.singletonList(SchemaChange.updateColumnNullability("k", true));
        assertThatThrownBy(() -> schemaManager.commitChanges(changes))
                .hasMessageContaining("Cannot change nullability of primary key");
    }

    @Test
    public void testUpdateFieldTypeWithNullabilityChange() throws Exception {
        Schema schema =
                Schema.newBuilder()
                        .column("f0", DataTypes.INT())
                        .column("f1", DataTypes.BIGINT())
                        .build();
        schemaManager.createTable(schema);

        // enable null-to-not-null
        schemaManager.commitChanges(
                Collections.singletonList(
                        SchemaChange.setOption(
                                CoreOptions.DISABLE_ALTER_COLUMN_NULL_TO_NOT_NULL.key(), "false")));

        // updateColumnType with keepNullability=true should preserve nullability
        TableSchema tableSchema =
                schemaManager.commitChanges(
                        Collections.singletonList(
                                SchemaChange.updateColumnType(
                                        "f0", DataTypes.BIGINT().notNull(), true)));
        assertThat(tableSchema.fields().get(0).type()).isEqualTo(DataTypes.BIGINT());
        assertThat(tableSchema.fields().get(0).type().isNullable()).isTrue();

        // updateColumnType with keepNullability=false should update nullability
        tableSchema =
                schemaManager.commitChanges(
                        Collections.singletonList(
                                SchemaChange.updateColumnType(
                                        "f0", DataTypes.DOUBLE().notNull(), false)));
        assertThat(tableSchema.fields().get(0).type()).isEqualTo(DataTypes.DOUBLE().notNull());
        assertThat(tableSchema.fields().get(0).type().isNullable()).isFalse();
    }

    @Test
    public void testUpdateNestedColumnNullability() throws Exception {
        RowType innerType =
                RowType.of(
                        new DataField(2, "f1", DataTypes.INT()),
                        new DataField(3, "f2", DataTypes.BIGINT()));
        RowType outerType =
                RowType.of(
                        new DataField(0, "k", DataTypes.INT()), new DataField(1, "v", innerType));

        Schema schema =
                new Schema(
                        outerType.getFields(),
                        Collections.singletonList("k"),
                        Collections.emptyList(),
                        new HashMap<>(),
                        "");
        schemaManager.createTable(schema);

        // enable null-to-not-null
        schemaManager.commitChanges(
                Collections.singletonList(
                        SchemaChange.setOption(
                                CoreOptions.DISABLE_ALTER_COLUMN_NULL_TO_NOT_NULL.key(), "false")));

        // update nested field nullability
        TableSchema tableSchema =
                schemaManager.commitChanges(
                        Collections.singletonList(
                                SchemaChange.updateColumnNullability(
                                        new String[] {"v", "f1"}, false)));
        RowType resultType = tableSchema.logicalRowType();
        RowType nestedType = (RowType) resultType.getFields().get(1).type();
        assertThat(nestedType.getFields().get(0).type().isNullable()).isFalse();
        assertThat(nestedType.getFields().get(1).type().isNullable()).isTrue();
    }

    @Test
    public void testUpdateColumnNullabilityWithData() throws Exception {
        Schema schema =
                new Schema(
                        RowType.of(DataTypes.INT(), DataTypes.BIGINT()).getFields(),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        new HashMap<>(),
                        "");
        schemaManager.createTable(schema);

        FileStoreTable table = FileStoreTableFactory.create(LocalFileIO.create(), tablePath);

        StreamTableWrite write = table.newWrite(commitUser);
        write.write(GenericRow.of(1, 1L));
        write.write(GenericRow.of(2, null));
        TableCommitImpl commit = table.newCommit(commitUser);
        commit.commit(0, write.prepareCommit(true, 0));
        write.close();
        commit.close();

        // enable null-to-not-null
        schemaManager.commitChanges(
                SchemaChange.setOption(
                        CoreOptions.DISABLE_ALTER_COLUMN_NULL_TO_NOT_NULL.key(), "false"));
        // change f0 to NOT NULL
        schemaManager.commitChanges(SchemaChange.updateColumnNullability("f0", false));

        table = FileStoreTableFactory.create(LocalFileIO.create(), tablePath);

        // data written before nullability change should still be readable
        List<String> rows = readRecords(table, null);
        assertThat(rows).containsExactlyInAnyOrder("1, 1", "2, NULL");

        // write new data after nullability change
        write = table.newWrite(commitUser);
        write.write(GenericRow.of(3, 3L));
        commit = table.newCommit(commitUser);
        commit.commit(1, write.prepareCommit(true, 1));
        write.close();
        commit.close();

        rows = readRecords(table, null);
        assertThat(rows).containsExactlyInAnyOrder("1, 1", "2, NULL", "3, 3");
    }

    @Test
    public void testRenameField() throws Exception {
        Schema schema =
                new Schema(
                        RowType.of(DataTypes.INT(), DataTypes.BIGINT()).getFields(),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        new HashMap<>(),
                        "");
        schemaManager.createTable(schema);
        assertThat(schemaManager.latest().get().fieldNames()).containsExactly("f0", "f1");

        // Rename "f0" to "f01", "f1" to "f0", "f01" to "f1"
        schemaManager.commitChanges(
                Collections.singletonList(SchemaChange.renameColumn("f0", "f01")));
        schemaManager.commitChanges(
                Collections.singletonList(SchemaChange.renameColumn("f1", "f0")));
        assertThat(schemaManager.latest().get().fieldNames()).containsExactly("f01", "f0");
        schemaManager.commitChanges(
                Collections.singletonList(SchemaChange.renameColumn("f01", "f1")));
        assertThat(schemaManager.latest().get().fieldNames()).containsExactly("f1", "f0");

        assertThatThrownBy(
                        () ->
                                schemaManager.commitChanges(
                                        Collections.singletonList(
                                                SchemaChange.renameColumn("f0", "f1"))))
                .isInstanceOf(Catalog.ColumnAlreadyExistException.class)
                .hasMessage(
                        String.format(
                                "Column %s already exists in the %s table.",
                                "f1", identifier.getFullName()));
    }

    @Test
    public void testRenameColumnPreservesStatsMode() throws Exception {
        schemaManager.createTable(
                scoreSchema()
                        .column("score.raw", DataTypes.INT())
                        .column("quality.raw", DataTypes.INT())
                        .option("metadata.stats-mode", "none")
                        .option("fields.score.raw.stats-mode", "counts")
                        .build());

        TableSchema renamed =
                schemaManager.commitChanges(SchemaChange.renameColumn("score", "quality"));
        assertThat(renamed.options())
                .doesNotContainKeys("fields.score.stats-mode", "fields.quality.raw.stats-mode")
                .containsEntry("fields.quality.stats-mode", "full")
                .containsEntry("fields.score.raw.stats-mode", "counts");
        assertThat(writeAndGetStatsColumns(GenericRow.of(1, 2, 3)))
                .containsExactly("quality", "score.raw");
    }

    @Test
    public void testRenameColumnsKeepsExplicitStatsModes() throws Exception {
        schemaManager.createTable(
                scoreSchema()
                        .column("rating", DataTypes.INT())
                        .column("id", DataTypes.INT())
                        .option("fields.rating.stats-mode", "full")
                        .build());

        TableSchema renamed =
                schemaManager.commitChanges(
                        SchemaChange.setOption("fields.quality.stats-mode", "none"),
                        SchemaChange.renameColumn("score", "quality"),
                        SchemaChange.renameColumn("rating", "rank"),
                        SchemaChange.setOption("fields.rank.stats-mode", "none"));
        assertThat(renamed.options())
                .doesNotContainKeys("fields.score.stats-mode", "fields.rating.stats-mode")
                .containsEntry("fields.quality.stats-mode", "none")
                .containsEntry("fields.rank.stats-mode", "none");
        assertThat(writeAndGetStatsColumns(GenericRow.of(1, 2, 3))).containsExactly("id");
    }

    @Test
    public void testRenameColumnDoesNotInheritDroppedStatsMode() throws Exception {
        schemaManager.createTable(
                scoreSchema()
                        .column("quality", DataTypes.INT())
                        .option("fields.quality.stats-mode", "none")
                        .build());

        TableSchema renamed =
                schemaManager.commitChanges(
                        SchemaChange.dropColumn("quality"),
                        SchemaChange.renameColumn("score", "quality"));
        assertThat(renamed.options())
                .doesNotContainKey("fields.score.stats-mode")
                .containsEntry("fields.quality.stats-mode", "full");
    }

    @Test
    public void testRenameDottedColumnPreservesStatsMode() throws Exception {
        schemaManager.createTable(
                Schema.newBuilder()
                        .column("score", DataTypes.INT())
                        .column("score.raw", DataTypes.INT())
                        .option("fields.score.raw.stats-mode", "none")
                        .build());

        TableSchema renamed =
                schemaManager.commitChanges(SchemaChange.renameColumn("score.raw", "quality.raw"));
        assertThat(renamed.options())
                .doesNotContainKey("fields.score.raw.stats-mode")
                .containsEntry("fields.quality.raw.stats-mode", "none");
        assertThat(writeAndGetStatsColumns(GenericRow.of(1, 2))).containsExactly("score");
    }

    @Test
    public void testRenameColumnRejectsAmbiguousStatsPath() throws Exception {
        TableSchema original =
                schemaManager.createTable(
                        scoreSchema()
                                .column(
                                        "data",
                                        DataTypes.ROW(DataTypes.FIELD(2, "raw", DataTypes.INT())))
                                .build());

        assertThatThrownBy(
                        () ->
                                schemaManager.commitChanges(
                                        SchemaChange.renameColumn("score", "data.raw")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Nested-field path is not supported on ROW field 'data'");
        assertThat(schemaManager.listAllIds()).containsExactly(original.id());
    }

    @Test
    public void testRenameColumnAndResetStatsMode() throws Exception {
        schemaManager.createTable(scoreSchema().build());

        TableSchema renamed =
                schemaManager.commitChanges(
                        SchemaChange.renameColumn("score", "quality"),
                        SchemaChange.removeOption("fields.score.stats-mode"));
        assertThat(renamed.options())
                .doesNotContainKeys("fields.score.stats-mode", "fields.quality.stats-mode");
    }

    @Test
    public void testRenameColumnAndReuseNameWithSameStatsMode() throws Exception {
        schemaManager.createTable(scoreSchema().build());

        TableSchema renamed =
                schemaManager.commitChanges(
                        SchemaChange.renameColumn("score", "quality"),
                        SchemaChange.addColumn("score", DataTypes.INT()),
                        SchemaChange.setOption("fields.score.stats-mode", "full"));
        assertThat(renamed.options())
                .containsEntry("fields.score.stats-mode", "full")
                .containsEntry("fields.quality.stats-mode", "full");
    }

    @Test
    public void testResetStatsModeAfterSwappingColumnNames() throws Exception {
        schemaManager.createTable(
                scoreSchema()
                        .column("quality", DataTypes.INT())
                        .option("fields.quality.stats-mode", "none")
                        .build());

        TableSchema renamed =
                schemaManager.commitChanges(
                        SchemaChange.renameColumn("score", "tmp"),
                        SchemaChange.renameColumn("quality", "score"),
                        SchemaChange.renameColumn("tmp", "quality"),
                        SchemaChange.removeOption("fields.score.stats-mode"));
        assertThat(renamed.options())
                .doesNotContainKeys("fields.score.stats-mode", "fields.tmp.stats-mode")
                .containsEntry("fields.quality.stats-mode", "full");
    }

    private Schema.Builder scoreSchema() {
        return Schema.newBuilder()
                .column("score", DataTypes.INT())
                .option("fields.score.stats-mode", "full");
    }

    private List<String> writeAndGetStatsColumns(GenericRow row) throws Exception {
        FileStoreTable table = FileStoreTableFactory.create(LocalFileIO.create(), tablePath);
        try (StreamTableWrite write = table.newWrite(commitUser);
                TableCommitImpl commit = table.newCommit(commitUser)) {
            write.write(row);
            commit.commit(0, write.prepareCommit(true, 0));
        }
        List<DataSplit> splits = table.newSnapshotReader().read().dataSplits();
        return splits.get(0).dataFiles().get(0).valueStatsCols();
    }

    @Test
    public void testRenamePrimaryKeyColumn() throws Exception {
        Schema schema =
                new Schema(
                        RowType.of(DataTypes.INT(), DataTypes.BIGINT()).getFields(),
                        Lists.newArrayList("f0"),
                        Lists.newArrayList("f0", "f1"),
                        Maps.newHashMap(),
                        "");

        schemaManager.createTable(schema);
        assertThat(schemaManager.latest().get().fieldNames()).containsExactly("f0", "f1");

        schemaManager.commitChanges(SchemaChange.renameColumn("f1", "f1_"));
        TableSchema newSchema = schemaManager.latest().get();
        assertThat(newSchema.fieldNames()).containsExactly("f0", "f1_");
        assertThat(newSchema.primaryKeys()).containsExactlyInAnyOrder("f0", "f1_");

        assertThatThrownBy(
                        () -> schemaManager.commitChanges(SchemaChange.renameColumn("f0", "f0_")))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessage("Cannot rename partition column: [f0]");
    }

    @Test
    public void testAlterRenamedPrimaryKey() throws Exception {
        TableSchema original =
                schemaManager.createTable(
                        Schema.newBuilder()
                                .column("shard", DataTypes.INT())
                                .column("id", DataTypes.INT())
                                .primaryKey("shard", "id")
                                .option("bucket", "4")
                                .option("bucket-key", "shard")
                                .build());
        SchemaChange rename = SchemaChange.renameColumn("id", "account");

        assertThatThrownBy(
                        () ->
                                schemaManager.commitChanges(
                                        rename,
                                        SchemaChange.updateColumnType(
                                                "account", DataTypes.BIGINT().notNull())))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessage("Cannot update primary key");
        assertThatThrownBy(
                        () ->
                                schemaManager.commitChanges(
                                        rename,
                                        SchemaChange.updateColumnNullability("account", true)))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessage("Cannot change nullability of primary key");
        assertThatThrownBy(
                        () ->
                                schemaManager.commitChanges(
                                        rename,
                                        SchemaChange.dropColumn("account"),
                                        SchemaChange.addColumn("account", DataTypes.INT())))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessage("Cannot drop partition key or primary key: [account]");
        assertThat(schemaManager.listAllIds()).containsExactly(original.id());
    }

    @Test
    public void testReuseOldPrimaryKeyName() throws Exception {
        schemaManager.createTable(
                Schema.newBuilder().column("id", DataTypes.INT()).primaryKey("id").build());

        TableSchema schema =
                schemaManager.commitChanges(
                        SchemaChange.renameColumn("id", "account"),
                        SchemaChange.addColumn("id", DataTypes.INT()),
                        SchemaChange.updateColumnType("id", DataTypes.BIGINT()));

        assertThat(schema.primaryKeys()).containsExactly("account");
        assertThat(schema.logicalRowType().getTypeAt(1)).isEqualTo(DataTypes.BIGINT());
    }

    @Test
    public void testReuseIntermediatePrimaryKeyName() throws Exception {
        schemaManager.createTable(
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("group_id", DataTypes.INT())
                        .primaryKey("id")
                        .option("bucket", "1")
                        .option("bucket-key", "id")
                        .build());

        TableSchema schema =
                schemaManager.commitChanges(
                        SchemaChange.renameColumn("id", "account"),
                        SchemaChange.renameColumn("account", "customer"),
                        SchemaChange.renameColumn("group_id", "account"));

        assertThat(schema.primaryKeys()).containsExactly("customer");
        assertThat(schema.bucketKeys()).containsExactly("customer");

        FileStoreTable table = FileStoreTableFactory.create(LocalFileIO.create(), tablePath);
        try (StreamTableWrite write = table.newWrite(commitUser);
                TableCommitImpl commit = table.newCommit(commitUser)) {
            write.write(GenericRow.of(11, 7));
            write.write(GenericRow.of(22, 7));
            commit.commit(0, write.prepareCommit(true, 0));
        }
        assertThat(readRecords(table, null)).containsExactlyInAnyOrder("11, 7", "22, 7");
    }

    @Test
    public void testSetSequenceFieldAfterSwap() throws Exception {
        schemaManager.createTable(
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("x", DataTypes.INT())
                        .column("y", DataTypes.INT())
                        .primaryKey("id")
                        .option("bucket", "1")
                        .option("sequence.field", "x")
                        .build());

        TableSchema schema =
                schemaManager.commitChanges(
                        SchemaChange.renameColumn("x", "tmp"),
                        SchemaChange.renameColumn("y", "x"),
                        SchemaChange.renameColumn("tmp", "y"),
                        SchemaChange.setOption("sequence.field", "x"));
        assertThat(schema.fieldNames()).containsExactly("id", "y", "x");
        assertThat(schema.options()).containsEntry("sequence.field", "x");

        FileStoreTable table = FileStoreTableFactory.create(LocalFileIO.create(), tablePath);
        try (StreamTableWrite write = table.newWrite(commitUser);
                TableCommitImpl commit = table.newCommit(commitUser)) {
            write.write(GenericRow.of(1, 1, 100));
            write.write(GenericRow.of(1, 2, 99));
            commit.commit(0, write.prepareCommit(true, 0));
        }
        assertThat(readRecords(table, null)).containsExactly("1, 1, 100");
    }

    @Test
    public void testRenameThroughTemporaryColumnWithComma() throws Exception {
        TableSchema original =
                schemaManager.createTable(
                        Schema.newBuilder()
                                .column("id", DataTypes.INT())
                                .column("quote", DataTypes.INT())
                                .column("price", DataTypes.INT())
                                .column("USD", DataTypes.INT())
                                .primaryKey("id")
                                .option("bucket", "1")
                                .option("sequence.field", "quote")
                                .build());

        SchemaChange rename = SchemaChange.renameColumn("quote", "price,USD");
        assertThatThrownBy(() -> schemaManager.commitChanges(rename))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("sequence.field");
        assertThat(schemaManager.listAllIds()).containsExactly(original.id());

        TableSchema schema =
                schemaManager.commitChanges(
                        rename, SchemaChange.renameColumn("price,USD", "amount"));
        assertThat(schema.options()).containsEntry("sequence.field", "amount");
    }

    @Test
    public void testReuseRenameSource() throws Exception {
        schemaManager.createTable(
                Schema.newBuilder()
                        .column("k", DataTypes.INT())
                        .column("v", DataTypes.INT())
                        .primaryKey("k")
                        .option("bucket", "1")
                        .option("bucket-key", "k")
                        .option("sequence.field", "v")
                        .build());

        TableSchema schema =
                schemaManager.commitChanges(
                        SchemaChange.renameColumn("k", "id"),
                        SchemaChange.renameColumn("v", "k"),
                        SchemaChange.renameColumn("k", "amount"));
        assertThat(schema.fieldNames()).containsExactly("id", "amount");
        assertThat(schema.primaryKeys()).containsExactly("id");
        assertThat(schema.bucketKeys()).containsExactly("id");
        assertThat(schema.options()).containsEntry("sequence.field", "amount");
    }

    @Test
    public void testSwapPrimaryKeyColumns() throws Exception {
        schemaManager.createTable(
                Schema.newBuilder()
                        .column("region", DataTypes.INT())
                        .column("id", DataTypes.INT())
                        .primaryKey("region", "id")
                        .option("bucket", "4")
                        .option("bucket-key", "id, region")
                        .option("sequence.field", "id")
                        .build());

        TableSchema schema =
                schemaManager.commitChanges(
                        SchemaChange.renameColumn("id", "tmp"),
                        SchemaChange.renameColumn("region", "id"),
                        SchemaChange.renameColumn("tmp", "region"));

        assertThat(schema.primaryKeys()).containsExactly("id", "region");
        assertThat(schema.bucketKeys()).containsExactly("region", "id");
        assertThat(schema.options()).containsEntry("sequence.field", "region");
    }

    @Test
    public void testRenameBucketKeyColumn() throws Exception {
        Schema schema =
                new Schema(
                        RowType.of(DataTypes.INT(), DataTypes.BIGINT()).getFields(),
                        ImmutableList.of(),
                        Lists.newArrayList("f0", "f1"),
                        ImmutableMap.of(
                                CoreOptions.BUCKET_KEY.key(),
                                "f1,f0",
                                CoreOptions.BUCKET.key(),
                                "16"),
                        "");

        schemaManager.createTable(schema);
        schemaManager.commitChanges(SchemaChange.renameColumn("f0", "f0_"));
        TableSchema newSchema = schemaManager.latest().get();

        assertThat(newSchema.options().get(CoreOptions.BUCKET_KEY.key())).isEqualTo("f1,f0_");
    }

    @ParameterizedTest
    @CsvSource({"sku, items", "items, history"})
    public void testRenameArrayPreservesAggregationOptions(String nestedKey, String sequenceField)
            throws Exception {
        RowType item =
                DataTypes.ROW(
                        DataTypes.FIELD(0, nestedKey, DataTypes.INT()),
                        DataTypes.FIELD(1, sequenceField, DataTypes.INT()));
        schemaManager.createTable(
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("items", DataTypes.ARRAY(item))
                        .primaryKey("id")
                        .option("bucket", "1")
                        .option("merge-engine", "aggregation")
                        .option("fields.items.aggregate-function", "nested_update")
                        .option("fields.items.nested-key", nestedKey)
                        .option("fields.items.count-limit", "10")
                        .option("fields.items.nested-sequence-field", sequenceField)
                        .option("fields.items.nested-key-null-strategy", "ignore")
                        .build());

        TableSchema renamed =
                schemaManager.commitChanges(SchemaChange.renameColumn("items", "history"));
        assertThat(renamed.options())
                .doesNotContainKeys(
                        "fields.items.aggregate-function",
                        "fields.items.nested-key",
                        "fields.items.count-limit",
                        "fields.items.nested-sequence-field",
                        "fields.items.nested-key-null-strategy")
                .containsEntry("fields.history.aggregate-function", "nested_update")
                .containsEntry("fields.history.nested-key", nestedKey)
                .containsEntry("fields.history.count-limit", "10")
                .containsEntry("fields.history.nested-sequence-field", sequenceField)
                .containsEntry("fields.history.nested-key-null-strategy", "ignore");
    }

    @Test
    public void testRenameCollectPreservesCountLimit() throws Exception {
        schemaManager.createTable(
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("scores", DataTypes.ARRAY(DataTypes.INT()))
                        .primaryKey("id")
                        .option("bucket", "1")
                        .option("merge-engine", "aggregation")
                        .option("fields.scores.aggregate-function", "collect")
                        .option("fields.scores.count-limit", "-2")
                        .build());

        TableSchema renamed =
                schemaManager.commitChanges(SchemaChange.renameColumn("scores", "ratings"));
        assertThat(renamed.options())
                .doesNotContainKeys("fields.scores.aggregate-function", "fields.scores.count-limit")
                .containsEntry("fields.ratings.aggregate-function", "collect")
                .containsEntry("fields.ratings.count-limit", "-2");
    }

    @Test
    public void testDropField() throws Exception {
        Schema schema =
                new Schema(
                        RowType.of(
                                        DataTypes.INT(),
                                        DataTypes.BIGINT(),
                                        DataTypes.INT(),
                                        DataTypes.BIGINT())
                                .getFields(),
                        Collections.singletonList("f0"),
                        Arrays.asList("f0", "f2"),
                        new HashMap<>(),
                        "");
        schemaManager.createTable(schema);
        assertThat(schemaManager.latest().get().fieldNames())
                .containsExactly("f0", "f1", "f2", "f3");

        schemaManager.commitChanges(Collections.singletonList(SchemaChange.dropColumn("f1")));
        assertThat(schemaManager.latest().get().fieldNames()).containsExactly("f0", "f2", "f3");

        assertThatThrownBy(
                        () ->
                                schemaManager.commitChanges(
                                        Collections.singletonList(SchemaChange.dropColumn("f0"))))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessage(String.format("Cannot drop partition key or primary key: [%s]", "f0"));

        assertThatThrownBy(
                        () ->
                                schemaManager.commitChanges(
                                        Collections.singletonList(SchemaChange.dropColumn("f2"))))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessage(String.format("Cannot drop partition key or primary key: [%s]", "f2"));
    }

    @Test
    public void testDropAllFields() throws Exception {
        Schema schema =
                new Schema(
                        RowType.of(DataTypes.INT(), DataTypes.BIGINT()).getFields(),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        new HashMap<>(),
                        "");
        schemaManager.createTable(schema);
        assertThat(schemaManager.latest().get().fieldNames()).containsExactly("f0", "f1");

        schemaManager.commitChanges(Collections.singletonList(SchemaChange.dropColumn("f0")));
        assertThat(schemaManager.latest().get().fieldNames()).containsExactly("f1");

        assertThatThrownBy(
                        () ->
                                schemaManager.commitChanges(
                                        Collections.singletonList(SchemaChange.dropColumn("f100"))))
                .isInstanceOf(Catalog.ColumnNotExistException.class)
                .hasMessage(
                        String.format(
                                "Column %s does not exist in the %s table.",
                                "f100", identifier.getFullName()));

        assertThatThrownBy(
                        () ->
                                schemaManager.commitChanges(
                                        Collections.singletonList(SchemaChange.dropColumn("f1"))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Cannot drop all fields in table");
    }

    @Test
    public void testCreateAlterSystemField() throws Exception {
        Schema schema2 =
                new Schema(
                        RowType.of(
                                        new DataType[] {DataTypes.INT(), DataTypes.BIGINT()},
                                        new String[] {"f0", "_KEY_f1"})
                                .getFields(),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        new HashMap<>(),
                        "");
        assertThatThrownBy(() -> schemaManager.createTable(schema2))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage(
                        String.format(
                                "Field name[%s] in schema cannot start with [%s]",
                                "_KEY_f1", KEY_FIELD_PREFIX));

        Schema schema =
                new Schema(
                        RowType.of(DataTypes.INT(), DataTypes.BIGINT()).getFields(),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        new HashMap<>(),
                        "");
        schemaManager.createTable(schema);

        assertThatThrownBy(
                        () ->
                                schemaManager.commitChanges(
                                        Collections.singletonList(
                                                SchemaChange.renameColumn("f0", "_VALUE_KIND"))))
                .satisfies(
                        anyCauseMatches(
                                RuntimeException.class,
                                String.format(
                                        "Field name[%s] in schema cannot be exist in %s",
                                        "_VALUE_KIND", SYSTEM_FIELD_NAMES)));
    }

    @Test
    public void testPushDownEvolutionSafeFilter() throws Exception {
        Schema schema =
                new Schema(
                        RowType.of(DataTypes.INT(), DataTypes.BIGINT()).getFields(),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        Collections.singletonMap("write-only", "true"),
                        "");
        schemaManager.createTable(schema);

        FileStoreTable table = FileStoreTableFactory.create(LocalFileIO.create(), tablePath);

        try (StreamTableWrite write = table.newWrite(commitUser);
                TableCommitImpl commit = table.newCommit(commitUser)) {
            // file 1
            write.write(GenericRow.of(1, 1L));
            commit.commit(1, write.prepareCommit(false, 1));

            // file 2
            write.write(GenericRow.of(2, 2L));
            commit.commit(2, write.prepareCommit(false, 2));
        }

        schemaManager.commitChanges(
                Collections.singletonList(SchemaChange.updateColumnType("f0", DataTypes.STRING())));
        table = FileStoreTableFactory.create(LocalFileIO.create(), tablePath);

        try (StreamTableWrite write = table.newWrite(commitUser);
                TableCommitImpl commit = table.newCommit(commitUser)) {
            // file 3
            write.write(GenericRow.of(BinaryString.fromString("0"), 3L));
            commit.commit(3, write.prepareCommit(false, 3));

            // file 4
            write.write(GenericRow.of(BinaryString.fromString("3"), 3L));
            commit.commit(4, write.prepareCommit(false, 4));
        }

        PredicateBuilder builder = new PredicateBuilder(table.schema().logicalRowType());
        // p: f0 >= '3' && f1 >= 2L
        Predicate p =
                PredicateBuilder.and(
                        builder.greaterOrEqual(0, BinaryString.fromString("3")),
                        builder.greaterOrEqual(1, 2L));
        // file 1 will be filtered by f1 >= 2L
        // file 2 won't be filtered because f0 >= '3' is not safe
        // file 3 will be filtered by f0 >= '3'
        // file 4 won't be filtered
        List<String> rows = readRecords(table, p);
        assertThat(rows).containsExactlyInAnyOrder("2, 2", "3, 3");
    }

    @Test
    public void testRenameNestedFieldPreservesParentAggregation() throws Exception {
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(), tablePath)) {
            Identifier identifier = new Identifier("db", "events");
            catalog.createDatabase(identifier.getDatabaseName(), false);
            catalog.createTable(
                    identifier,
                    Schema.newBuilder()
                            .column("id", DataTypes.INT())
                            .column(
                                    "payload",
                                    DataTypes.ROW(
                                            DataTypes.FIELD(0, "old_status", DataTypes.INT()),
                                            DataTypes.FIELD(1, "message", DataTypes.INT())))
                            .column("status", DataTypes.INT())
                            .primaryKey("id")
                            .option("bucket", "1")
                            .option("merge-engine", "aggregation")
                            .option("fields.payload.aggregate-function", "first_value")
                            .build(),
                    false);

            FileStoreTable table = (FileStoreTable) catalog.getTable(identifier);
            try (StreamTableWrite write = table.newWrite(commitUser);
                    TableCommitImpl commit = table.newCommit(commitUser)) {
                write.write(GenericRow.of(1, GenericRow.of(11, 1000), 100));
                commit.commit(0, write.prepareCommit(false, 0));
            }

            catalog.alterTable(
                    identifier,
                    SchemaChange.renameColumn(new String[] {"payload", "old_status"}, "new_status"),
                    false);
            table = (FileStoreTable) catalog.getTable(identifier);
            RowType rowType = table.rowType();
            assertThat(((RowType) rowType.getTypeAt(1)).getFieldNames())
                    .containsExactly("new_status", "message");

            try (StreamTableWrite write = table.newWrite(commitUser);
                    TableCommitImpl commit = table.newCommit(commitUser)) {
                write.write(GenericRow.of(1, GenericRow.of(22, 2000), 200));
                commit.commit(1, write.prepareCommit(false, 1));
            }

            List<String> rows = new ArrayList<>();
            forEachRemaining(
                    table,
                    null,
                    row -> rows.add(DataFormatTestUtil.toStringWithRowKind(row, rowType)));
            assertThat(rows).containsExactly("1, (11, 1000), 200");
        }
    }

    @Test
    public void testRenameFieldReferencedByOptions() throws Exception {
        ImmutableMap.Builder<String, String> mapBuilder = ImmutableMap.builder();

        Schema schema =
                new Schema(
                        ImmutableList.of(
                                new DataField(0, "f0", DataTypes.INT()),
                                new DataField(1, "f1", DataTypes.INT()),
                                new DataField(2, "f2", DataTypes.INT()),
                                new DataField(3, "f3", DataTypes.INT()),
                                new DataField(
                                        4,
                                        "f4",
                                        DataTypes.ARRAY(
                                                DataTypes.ROW(
                                                        new DataField(5, "f5", DataTypes.INT())))),
                                new DataField(6, "f6", DataTypes.ARRAY(DataTypes.INT()))),
                        ImmutableList.of("f0"),
                        ImmutableList.of(),
                        mapBuilder
                                .put(SEQUENCE_FIELD.key(), "f1,f2")
                                .put(FIELDS_PREFIX + "." + "f3" + "." + IGNORE_RETRACT, "true")
                                .put(
                                        FIELDS_PREFIX + "." + "f4" + "." + AGG_FUNCTION,
                                        "nested_update")
                                .put(FIELDS_PREFIX + "." + "f4" + "." + NESTED_KEY, "f5")
                                .put(FIELDS_PREFIX + "." + "f6" + "." + AGG_FUNCTION, "collect")
                                .put(FIELDS_PREFIX + "." + "f6" + "." + DISTINCT, "true")
                                .build(),
                        "");

        schemaManager.createTable(schema);

        TableSchema newSchema =
                schemaManager.commitChanges(
                        SchemaChange.renameColumn("f1", "f1_"),
                        SchemaChange.renameColumn("f2", "f2_"),
                        SchemaChange.renameColumn("f3", "f3_"),
                        SchemaChange.renameColumn("f4", "f4_"),
                        // doesn't support rename nested columns currently
                        // SchemaChange.renameColumn("f5", "f5_"),
                        SchemaChange.renameColumn("f6", "f6_"));

        assertThat(newSchema.fieldNames()).containsExactly("f0", "f1_", "f2_", "f3_", "f4_", "f6_");

        assertThat(newSchema.options())
                .doesNotContainKeys(
                        FIELDS_PREFIX + "." + "f3" + "." + IGNORE_RETRACT,
                        FIELDS_PREFIX + "." + "f4" + "." + AGG_FUNCTION,
                        FIELDS_PREFIX + "." + "f4" + "." + NESTED_KEY,
                        FIELDS_PREFIX + "." + "f6" + "." + AGG_FUNCTION,
                        FIELDS_PREFIX + "." + "f6" + "." + DISTINCT);

        Map.Entry[] entries =
                ImmutableMap.of(
                                SEQUENCE_FIELD.key(),
                                "f1_,f2_",
                                FIELDS_PREFIX + "." + "f3_" + "." + IGNORE_RETRACT,
                                "true",
                                FIELDS_PREFIX + "." + "f4_" + "." + AGG_FUNCTION,
                                "nested_update",
                                FIELDS_PREFIX + "." + "f6_" + "." + AGG_FUNCTION,
                                "collect",
                                FIELDS_PREFIX + "." + "f6_" + "." + DISTINCT,
                                "true")
                        .entrySet()
                        .toArray(new Map.Entry[0]);

        assertThat(newSchema.options()).contains(entries);
    }

    @Test
    public void testRenameTopLevelColumnPreservesNestedKey() throws Exception {
        try (Catalog catalog = new FileSystemCatalog(LocalFileIO.create(), tablePath)) {
            Identifier orders = new Identifier("db", "orders");
            catalog.createDatabase(orders.getDatabaseName(), false);
            RowType item =
                    DataTypes.ROW(
                            DataTypes.FIELD(0, "sku", DataTypes.INT()),
                            DataTypes.FIELD(1, "category", DataTypes.INT()));
            catalog.createTable(
                    orders,
                    Schema.newBuilder()
                            .column("id", DataTypes.INT())
                            .column("sku", DataTypes.INT())
                            .column("items", DataTypes.ARRAY(item))
                            .primaryKey("id")
                            .option("bucket", "1")
                            .option("merge-engine", "aggregation")
                            .option("write-only", "true")
                            .option("file.format", "parquet")
                            .option("fields.items.aggregate-function", "nested_update")
                            .option("fields.items.nested-key", "sku")
                            .build(),
                    false);

            FileStoreTable table = (FileStoreTable) catalog.getTable(orders);
            try (StreamTableWrite write = table.newWrite(commitUser);
                    TableCommitImpl commit = table.newCommit(commitUser)) {
                for (int sku : new int[] {11, 22}) {
                    GenericArray items = new GenericArray(new Object[] {GenericRow.of(sku, 7)});
                    write.write(GenericRow.of(1, 42, items));
                    commit.commit(sku, write.prepareCommit(false, sku));
                }
            }

            assertThat(readItemSkus(table)).containsExactlyInAnyOrder(11, 22);
            catalog.alterTable(orders, SchemaChange.renameColumn("sku", "category"), false);
            FileStoreTable renamed = (FileStoreTable) catalog.getTable(orders);
            assertThat(readItemSkus(renamed)).containsExactlyInAnyOrder(11, 22);
            assertThat(renamed.options()).containsEntry("fields.items.nested-key", "sku");
        }
    }

    private List<Integer> readItemSkus(FileStoreTable table) throws IOException {
        List<Integer> skus = new ArrayList<>();
        forEachRemaining(
                table,
                null,
                row -> {
                    InternalArray items = row.getArray(2);
                    for (int i = 0; i < items.size(); i++) {
                        skus.add(items.getRow(i, 2).getInt(0));
                    }
                });
        return skus;
    }

    @Test
    public void testRenameSequenceGroupMemberThroughTemporaryName() throws Exception {
        schemaManager.createTable(
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("s", DataTypes.INT())
                        .column("quote", DataTypes.INT())
                        .column("price", DataTypes.INT())
                        .column("USD", DataTypes.INT())
                        .primaryKey("id")
                        .option("bucket", "1")
                        .option("merge-engine", "partial-update")
                        .option("fields.s.sequence-group", "quote")
                        .build());

        TableSchema renamed =
                schemaManager.commitChanges(
                        SchemaChange.renameColumn("quote", "price,USD"),
                        SchemaChange.renameColumn("price", "quote"),
                        SchemaChange.renameColumn("price,USD", "amount"));

        FileStoreTable table = FileStoreTableFactory.create(LocalFileIO.create(), tablePath);
        try (StreamTableWrite write = table.newWrite(commitUser);
                TableCommitImpl commit = table.newCommit(commitUser)) {
            write.write(GenericRow.of(1, 20, 100, 101, 102));
            write.write(GenericRow.of(1, 10, 200, 201, 202));
            commit.commit(0, write.prepareCommit(true, 0));
        }
        assertThat(readRecords(table, null)).containsExactly("1, 20, 100, 201, 202");
        assertThat(renamed.options()).containsEntry("fields.s.sequence-group", "amount");

        assertThatThrownBy(
                        () ->
                                schemaManager.commitChanges(
                                        SchemaChange.renameColumn("amount", "quote,USD")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("fields.s.sequence-group");
        assertThat(schemaManager.latest().get().id()).isEqualTo(renamed.id());
    }

    @Test
    public void testTemporaryNameMatchingCompositeSequenceGroup() throws Exception {
        String deleteGroup = CoreOptions.PARTIAL_UPDATE_REMOVE_RECORD_ON_SEQUENCE_GROUP.key();
        schemaManager.createTable(
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("s", DataTypes.INT())
                        .column("t", DataTypes.INT())
                        .column("u", DataTypes.INT())
                        .column("a", DataTypes.INT())
                        .column("b", DataTypes.INT())
                        .primaryKey("id")
                        .option("bucket", "1")
                        .option("merge-engine", "partial-update")
                        .option("fields.s,t.sequence-group", "a")
                        .option("fields.u.sequence-group", "b")
                        .option("fields.u.sequence-group.sort-order", "descending")
                        .option(deleteGroup, "u")
                        .build());

        TableSchema renamed =
                schemaManager.commitChanges(
                        SchemaChange.renameColumn("u", "s,t"),
                        SchemaChange.renameColumn("s", "seq"),
                        SchemaChange.renameColumn("s,t", "rank"));
        assertThat(renamed.options())
                .containsEntry("fields.seq,t.sequence-group", "a")
                .containsEntry("fields.rank.sequence-group", "b")
                .containsEntry("fields.rank.sequence-group.sort-order", "descending")
                .containsEntry(deleteGroup, "rank");
    }

    @Test
    public void testOverrideSequenceGroupDuringRename() throws Exception {
        schemaManager.createTable(
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("s", DataTypes.INT())
                        .column("a", DataTypes.INT())
                        .column("b", DataTypes.INT())
                        .primaryKey("id")
                        .option("bucket", "1")
                        .option("merge-engine", "partial-update")
                        .option("fields.s.sequence-group", "a")
                        .option("fields.s.sequence-group.sort-order", "descending")
                        .build());

        TableSchema renamed =
                schemaManager.commitChanges(
                        SchemaChange.renameColumn("a", "tmp,field"),
                        SchemaChange.renameColumn("s", "seq"),
                        SchemaChange.setOption("fields.seq.sequence-group", "b"),
                        SchemaChange.removeOption("fields.seq.sequence-group.sort-order"),
                        SchemaChange.renameColumn("b", "value"),
                        SchemaChange.renameColumn("tmp,field", "amount"));
        assertThat(renamed.options())
                .containsEntry("fields.seq.sequence-group", "value")
                .doesNotContainKeys(
                        "fields.s.sequence-group",
                        "fields.s.sequence-group.sort-order",
                        "fields.seq.sequence-group.sort-order");
    }

    @Test
    public void testResetSequenceGroupAfterUnrelatedRename() throws Exception {
        String group = "fields.s,.sequence-group";
        schemaManager.createTable(
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("s", DataTypes.INT())
                        .column("amount", DataTypes.INT())
                        .column("v", DataTypes.INT())
                        .primaryKey("id")
                        .option("bucket", "1")
                        .option("merge-engine", "partial-update")
                        .option(group, "amount")
                        .build());

        TableSchema renamed =
                schemaManager.commitChanges(
                        SchemaChange.renameColumn("v", "note"), SchemaChange.removeOption(group));
        assertThat(renamed.options()).doesNotContainKeys(group, "fields.s.sequence-group");
    }

    @Test
    public void testRenameWithTrailingFieldSeparator() throws Exception {
        schemaManager.createTable(
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("ts", DataTypes.INT())
                        .primaryKey("id")
                        .option("bucket", "2")
                        .option("bucket-key", "id,")
                        .option("sequence.field", "ts,")
                        .build());

        TableSchema renamed =
                schemaManager.commitChanges(
                        SchemaChange.renameColumn("id", "account"),
                        SchemaChange.renameColumn("ts", "event_time"));
        assertThat(renamed.bucketKeys()).containsExactly("account");
        assertThat(renamed.options())
                .containsEntry("bucket-key", "account")
                .containsEntry("sequence.field", "event_time");
    }

    @Test
    public void testSwapSequenceGroupsKeepsDeleteGroup() throws Exception {
        String deleteGroup = CoreOptions.PARTIAL_UPDATE_REMOVE_RECORD_ON_SEQUENCE_GROUP.key();
        schemaManager.createTable(
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("s", DataTypes.INT())
                        .column("t", DataTypes.INT())
                        .column("a", DataTypes.INT())
                        .column("b", DataTypes.INT())
                        .primaryKey("id")
                        .option("bucket", "1")
                        .option("merge-engine", "partial-update")
                        .option("fields.s.sequence-group", "a")
                        .option("fields.t.sequence-group", "b")
                        .option(deleteGroup, "s")
                        .build());

        TableSchema schema =
                schemaManager.commitChanges(
                        SchemaChange.renameColumn("s", "tmp"),
                        SchemaChange.renameColumn("t", "s"),
                        SchemaChange.renameColumn("tmp", "t"));
        assertThat(schema.options())
                .containsEntry("fields.t.sequence-group", "a")
                .containsEntry("fields.s.sequence-group", "b")
                .containsEntry(deleteGroup, "t");
    }

    @Test
    public void testRenameSequenceGroupSortOrder() throws Exception {
        Schema schema =
                new Schema(
                        ImmutableList.of(
                                new DataField(0, "id", DataTypes.INT()),
                                new DataField(1, "s1", DataTypes.INT()),
                                new DataField(2, "s2", DataTypes.INT()),
                                new DataField(3, "descending", DataTypes.STRING())),
                        ImmutableList.of(),
                        ImmutableList.of("id"),
                        ImmutableMap.of(
                                "merge-engine",
                                "partial-update",
                                "fields.s1,s2.sequence-group",
                                "descending",
                                "fields.s1,s2.sequence-group.sort-order",
                                "descending"),
                        "");
        schemaManager.createTable(schema);
        TableSchema renamed =
                schemaManager.commitChanges(
                        SchemaChange.renameColumn("s1", "new_s1"),
                        SchemaChange.renameColumn("s2", "new_s2"),
                        SchemaChange.renameColumn("descending", "payload"));
        assertThat(renamed.options())
                .doesNotContainKeys(
                        "fields.s1,s2.sequence-group", "fields.s1,s2.sequence-group.sort-order")
                .containsEntry("fields.new_s1,new_s2.sequence-group", "payload")
                .containsEntry("fields.new_s1,new_s2.sequence-group.sort-order", "descending");
    }

    @Test
    public void testRenameSeqGroupFields() throws Exception {
        ImmutableMap.Builder<String, String> mapBuilder = ImmutableMap.builder();

        Schema schema =
                new Schema(
                        ImmutableList.of(
                                new DataField(0, "f0", DataTypes.INT()),
                                new DataField(1, "f1", DataTypes.INT()),
                                new DataField(2, "f2", DataTypes.INT()),
                                new DataField(3, "f3", DataTypes.INT()),
                                new DataField(4, "f4", DataTypes.INT()),
                                new DataField(5, "f5", DataTypes.INT()),
                                new DataField(6, "f6", DataTypes.INT())),
                        ImmutableList.of("f0"),
                        ImmutableList.of(),
                        mapBuilder
                                .put(FIELDS_PREFIX + "." + "f1,f2" + "." + SEQUENCE_GROUP, "f3")
                                .put(FIELDS_PREFIX + "." + "f4" + "." + SEQUENCE_GROUP, "f5,f6")
                                .build(),
                        "");

        schemaManager.createTable(schema);

        TableSchema newSchema =
                schemaManager.commitChanges(
                        SchemaChange.renameColumn("f1", "f1_"),
                        SchemaChange.renameColumn("f2", "f2_"),
                        SchemaChange.renameColumn("f3", "f3_"),
                        SchemaChange.renameColumn("f4", "f4_"),
                        SchemaChange.renameColumn("f5", "f5_"),
                        SchemaChange.renameColumn("f6", "f6_"));

        assertThat(newSchema.fieldNames())
                .containsExactly("f0", "f1_", "f2_", "f3_", "f4_", "f5_", "f6_");

        assertThat(newSchema.options())
                .doesNotContainKeys(
                        FIELDS_PREFIX + "." + "f1,f2" + "." + SEQUENCE_GROUP,
                        FIELDS_PREFIX + "." + "f4" + "." + SEQUENCE_GROUP);

        Map.Entry[] entries =
                ImmutableMap.of(
                                FIELDS_PREFIX + "." + "f1_,f2_" + "." + SEQUENCE_GROUP, "f3_",
                                FIELDS_PREFIX + "." + "f4_" + "." + SEQUENCE_GROUP, "f5_,f6_")
                        .entrySet()
                        .toArray(new Map.Entry[0]);

        assertThat(newSchema.options()).contains(entries);
    }

    private List<String> readRecords(FileStoreTable table, Predicate filter) throws IOException {
        List<String> results = new ArrayList<>();
        forEachRemaining(
                table,
                filter,
                rowData ->
                        results.add(
                                DataFormatTestUtil.toStringNoRowKind(rowData, table.rowType())));
        return results;
    }

    private void forEachRemaining(
            FileStoreTable table, Predicate filter, Consumer<InternalRow> consumer)
            throws IOException {
        SnapshotReader snapshotReader = table.newSnapshotReader();
        if (filter != null) {
            snapshotReader.withFilter(filter);
        }
        List<DataSplit> dataSplits = snapshotReader.read().dataSplits();

        for (Split split : dataSplits) {
            InnerTableRead read = table.newRead();
            if (filter != null) {
                read.withFilter(filter);
            }
            read.createReader(split).forEachRemaining(consumer);
        }
    }
}
