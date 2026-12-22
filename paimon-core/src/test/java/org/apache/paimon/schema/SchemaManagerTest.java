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

package org.apache.paimon.schema;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.FileSystemCatalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.fs.FileIOFinder;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.hadoop.HadoopFileIO;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.iceberg.IcebergOptions;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.options.ConfigOption;
import org.apache.paimon.options.Options;
import org.apache.paimon.reader.RecordReaderIterator;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.TableCommitImpl;
import org.apache.paimon.table.sink.TableWriteImpl;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.BigIntType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.DateType;
import org.apache.paimon.types.DoubleType;
import org.apache.paimon.types.IntType;
import org.apache.paimon.types.MapType;
import org.apache.paimon.types.RowType;
import org.apache.paimon.types.VarCharType;
import org.apache.paimon.types.VariantType;
import org.apache.paimon.utils.ChangelogManager;
import org.apache.paimon.utils.DateTimeUtils;
import org.apache.paimon.utils.FailingFileIO;
import org.apache.paimon.utils.SnapshotManager;
import org.apache.paimon.utils.TablePublicationLock;
import org.apache.paimon.utils.TagManager;

import org.apache.paimon.shade.guava30.com.google.common.collect.ImmutableList;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.apache.paimon.CoreOptions.DELETION_VECTORS_ENABLED;
import static org.apache.paimon.CoreOptions.DELETION_VECTORS_MODIFIABLE;
import static org.apache.paimon.CoreOptions.IGNORE_DELETE;
import static org.apache.paimon.CoreOptions.IGNORE_UPDATE_BEFORE;
import static org.apache.paimon.CoreOptions.PARTIAL_UPDATE_REMOVE_RECORD_ON_DELETE;
import static org.apache.paimon.utils.FailingFileIO.retryArtificialException;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertEquals;

/** Test for {@link SchemaManager}. */
public class SchemaManagerTest {

    @TempDir java.nio.file.Path tempDir;

    private SchemaManager manager;
    private Path path;

    private final List<String> partitionKeys = Collections.singletonList("f0");
    private final List<String> primaryKeys = Arrays.asList("f0", "f1");
    private final Map<String, String> options = Collections.singletonMap("key", "value");
    private final RowType rowType = RowType.of(new IntType(), new BigIntType(), new VarCharType());
    private final RowType rowTypeWithSequenceField =
            RowType.of(new IntType(), new BigIntType(), new BigIntType(), new BigIntType());
    private final Schema schema =
            new Schema(rowType.getFields(), partitionKeys, primaryKeys, options, "");

    @BeforeEach
    public void beforeEach() throws IOException {
        // for failure tests
        String failingName = UUID.randomUUID().toString();
        FailingFileIO.reset(failingName, 100, 100);
        String root = FailingFileIO.getFailingPath(failingName, tempDir.toString());
        path = new Path(root);
        manager = new FileSystemSchemaManager(FileIOFinder.find(path), path);
    }

    @AfterEach
    public void afterEach() {
        // assert no temp file in schema directory
        File schema = new File(tempDir.toFile(), "schema");
        if (schema.exists()) {
            String[] versions = schema.list();
            assertThat(versions).isNotNull();
            for (String version : versions) {
                assertThat(version).doesNotStartWith(".");
            }
        }
    }

    @Test
    public void testCreateTable() throws Exception {
        TableSchema tableSchema = retryArtificialException(() -> manager.createTable(schema));

        Optional<TableSchema> latest = retryArtificialException(() -> manager.latest());

        List<DataField> fields =
                Arrays.asList(
                        new DataField(0, "f0", new org.apache.paimon.types.IntType(false)),
                        new DataField(1, "f1", new org.apache.paimon.types.BigIntType(false)),
                        new DataField(2, "f2", new org.apache.paimon.types.VarCharType()));

        assertThat(latest.isPresent()).isTrue();
        assertThat(tableSchema).isEqualTo(latest.get());
        assertThat(tableSchema.fields()).isEqualTo(fields);
        assertThat(tableSchema.partitionKeys()).isEqualTo(partitionKeys);
        assertThat(tableSchema.primaryKeys()).isEqualTo(primaryKeys);
        assertThat(tableSchema.options()).isEqualTo(options);
    }

    @Test
    public void testCreateTableIllegal() {
        assertThatThrownBy(
                        () ->
                                retryArtificialException(
                                        () ->
                                                manager.createTable(
                                                        new Schema(
                                                                rowType.getFields(),
                                                                partitionKeys,
                                                                primaryKeys,
                                                                Collections.singletonMap(
                                                                        CoreOptions.SEQUENCE_FIELD
                                                                                .key(),
                                                                        "f4"),
                                                                ""))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Sequence field: 'f4' can not be found in table schema.");
    }

    @Test
    public void testUpdateOptions() throws Exception {
        retryArtificialException(() -> manager.createTable(this.schema));
        retryArtificialException(
                () -> manager.commitChanges(SchemaChange.setOption("new_k", "new_v")));
        Optional<TableSchema> latest = retryArtificialException(() -> manager.latest());
        assertThat(latest.isPresent()).isTrue();
        assertThat(latest.get().options()).containsEntry("new_k", "new_v");
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("unchangedSchemaChanges")
    public void testCommitUnchangedSchema(String name, List<SchemaChange> changes)
            throws Exception {
        SchemaManager manager =
                new FileSystemSchemaManager(LocalFileIO.create(), new Path(tempDir.toString()));
        TableSchema original = manager.createTable(schema);

        TableSchema result = manager.commitChanges(changes);

        assertThat(result.id()).isEqualTo(original.id());
        assertThat(result.timeMillis()).isEqualTo(original.timeMillis());
        assertThat(result.toString()).isEqualTo(original.toString());
        assertThat(manager.latest().get().toString()).isEqualTo(original.toString());
        assertThat(manager.listAllIds()).containsExactly(original.id());
    }

    private static Stream<Arguments> unchangedSchemaChanges() {
        return Stream.of(
                Arguments.of("empty changes", Collections.emptyList()),
                Arguments.of(
                        "unchanged option",
                        Collections.singletonList(SchemaChange.setOption("key", "value"))),
                Arguments.of(
                        "absent option",
                        Collections.singletonList(SchemaChange.removeOption("missing"))),
                Arguments.of(
                        "unchanged table comment",
                        Collections.singletonList(SchemaChange.updateComment(""))),
                Arguments.of(
                        "unchanged column comment",
                        Collections.singletonList(SchemaChange.updateColumnComment("f2", null))),
                Arguments.of(
                        "unchanged column type",
                        Collections.singletonList(
                                SchemaChange.updateColumnType("f2", new VarCharType()))),
                Arguments.of(
                        "unchanged column nullability",
                        Collections.singletonList(
                                SchemaChange.updateColumnNullability("f2", true))),
                Arguments.of(
                        "unchanged column position",
                        Collections.singletonList(
                                SchemaChange.updateColumnPosition(
                                        SchemaChange.Move.after("f2", "f1")))),
                Arguments.of(
                        "added and removed option",
                        Arrays.asList(
                                SchemaChange.setOption("temporary", "value"),
                                SchemaChange.removeOption("temporary"))),
                Arguments.of(
                        "reverted column rename",
                        Arrays.asList(
                                SchemaChange.renameColumn("f2", "renamed"),
                                SchemaChange.renameColumn("renamed", "f2"))));
    }

    @Test
    public void testCommitLegacyPrimaryKeyNullability() throws Exception {
        FileSystemSchemaManager manager =
                new FileSystemSchemaManager(LocalFileIO.create(), new Path(tempDir.toString()));
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.BUCKET.key(), "1");
        options.put(CoreOptions.DISABLE_ALTER_COLUMN_NULL_TO_NOT_NULL.key(), "false");
        // Legacy clients could persist nullable primary keys without primary-key.nullable.
        TableSchema original =
                new TableSchema(
                        0,
                        Arrays.asList(
                                new DataField(0, "id", DataTypes.INT()),
                                new DataField(1, "payload", DataTypes.INT())),
                        1,
                        Collections.emptyList(),
                        Collections.singletonList("id"),
                        options,
                        "");
        assertThat(manager.commit(original)).isTrue();
        assertThat(manager.latest().get().fields().get(0).type().isNullable()).isTrue();

        TableSchema updated =
                manager.commitChanges(SchemaChange.updateColumnNullability("id", false));

        assertThat(updated.id()).isEqualTo(original.id() + 1);
        assertThat(updated.fields().get(0).type().isNullable()).isFalse();
        assertThat(manager.latest().get().fields()).isEqualTo(updated.fields());
        assertThat(manager.listAllIds()).containsExactlyInAnyOrder(original.id(), updated.id());
    }

    @Test
    public void testCommitUnchangedOptionOnNonEmptyTable() throws Exception {
        Path tableRoot = new Path(tempDir.toString());
        SchemaManager manager = new FileSystemSchemaManager(LocalFileIO.create(), tableRoot);
        TableSchema original = manager.createTable(schema);
        FileStoreTable table = FileStoreTableFactory.create(LocalFileIO.create(), tableRoot);
        String commitUser = UUID.randomUUID().toString();
        try (TableWriteImpl<?> write = table.newWrite(commitUser);
                TableCommitImpl commit = table.newCommit(commitUser)) {
            write.write(GenericRow.of(1, 2L, BinaryString.fromString("v")), 0);
            commit.commit(1, write.prepareCommit(false, 1));
        }

        assertThat(manager.commitChanges(SchemaChange.setOption("key", "value")).toString())
                .isEqualTo(original.toString());
        assertThat(manager.listAllIds()).containsExactly(original.id());
    }

    @ParameterizedTest(name = "{0}")
    @ValueSource(strings = {"scan.fallback-branch", "scan.primary-branch"})
    public void testCommitUnchangedBranchOptionAfterBranchDeletion(String optionKey)
            throws Exception {
        LocalFileIO fileIO = LocalFileIO.create();
        Path tableRoot = new Path(tempDir.toString());
        SchemaManager manager = new FileSystemSchemaManager(fileIO, tableRoot);
        TableSchema original = manager.createTable(schema);
        FileStoreTable table = FileStoreTableFactory.create(fileIO, tableRoot);
        String branchName = "read_branch";
        table.createBranch(branchName);
        SchemaChange change = SchemaChange.setOption(optionKey, branchName);
        TableSchema updated = manager.commitChanges(change);

        TableSchema unchanged = manager.commitChanges(change);
        assertThat(unchanged.id()).isEqualTo(updated.id());
        assertThat(unchanged).isEqualTo(updated);

        table.deleteBranch(branchName);
        assertThat(manager.copyWithBranch(branchName).latest()).isEmpty();

        assertThatThrownBy(() -> manager.commitChanges(change))
                .isInstanceOf(RuntimeException.class)
                .hasMessageContaining(
                        String.format(
                                "Cannot set '%s' = '%s' because the branch '%s' does not exist.",
                                optionKey, branchName, branchName));
        assertThat(manager.listAllIds()).containsExactlyInAnyOrder(original.id(), updated.id());
    }

    @Test
    public void testCommitChangedSchemaWithUnchangedChanges() throws Exception {
        SchemaManager manager =
                new FileSystemSchemaManager(LocalFileIO.create(), new Path(tempDir.toString()));
        TableSchema original = manager.createTable(schema);
        List<SchemaChange> changes =
                Arrays.asList(
                        SchemaChange.setOption("key", "value"),
                        SchemaChange.setOption("new_k", "new_v"),
                        SchemaChange.updateComment("updated comment"));

        TableSchema updated = manager.commitChanges(changes);

        assertThat(updated.id()).isEqualTo(original.id() + 1);
        assertThat(updated.options()).containsEntry("new_k", "new_v");
        assertThat(updated.comment()).isEqualTo("updated comment");
        assertThat(manager.commitChanges(changes).toString()).isEqualTo(updated.toString());
        assertThat(manager.listAllIds()).containsExactlyInAnyOrder(original.id(), updated.id());
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testCommitChangesAfterConcurrentCommit(boolean allowSchemaReuse) throws Exception {
        Path tableRoot = new Path(tempDir.toString());
        FileSystemSchemaManager otherManager =
                new FileSystemSchemaManager(LocalFileIO.create(), tableRoot);
        TableSchema original = otherManager.createTable(schema);
        SchemaChange change = SchemaChange.setOption("key", "changed");
        FileSystemSchemaManager manager =
                new FileSystemSchemaManager(LocalFileIO.create(), tableRoot) {
                    @Override
                    public boolean commit(TableSchema newSchema) throws Exception {
                        // Another writer commits the requested change before our atomic write.
                        otherManager.commitChanges(change);
                        return super.commit(newSchema);
                    }
                };

        TableSchema result =
                manager.commitChanges(Collections.singletonList(change), allowSchemaReuse);

        assertThat(result.id()).isEqualTo(original.id() + (allowSchemaReuse ? 1 : 2));
        assertThat(result.options()).containsEntry("key", "changed");
        assertThat(result.toString()).isEqualTo(otherManager.latest().get().toString());
        assertThat(manager.listAllIds())
                .hasSize(allowSchemaReuse ? 2 : 3)
                .contains(original.id(), original.id() + 1);
    }

    @Test
    public void testCommitTypeAndOptionChangesWithoutAllocatingFieldIds() throws Exception {
        SchemaManager manager =
                new FileSystemSchemaManager(LocalFileIO.create(), new Path(tempDir.toString()));
        TableSchema original =
                manager.createTable(
                        Schema.newBuilder()
                                .column("id", DataTypes.INT())
                                .column("payload", DataTypes.INT())
                                .primaryKey("id")
                                .option("key", "value")
                                .build());

        TableSchema typeChanged =
                manager.commitChanges(SchemaChange.updateColumnType("payload", DataTypes.BIGINT()));

        assertThat(typeChanged.id()).isEqualTo(original.id() + 1);
        assertThat(typeChanged.highestFieldId()).isEqualTo(original.highestFieldId());
        assertThat(typeChanged.fields().get(1).type()).isEqualTo(DataTypes.BIGINT());

        TableSchema optionChanged = manager.commitChanges(SchemaChange.setOption("key", "changed"));

        assertThat(optionChanged.id()).isEqualTo(typeChanged.id() + 1);
        assertThat(optionChanged.highestFieldId()).isEqualTo(original.highestFieldId());
        assertThat(optionChanged.options()).containsEntry("key", "changed");
        assertThat(manager.listAllIds())
                .containsExactlyInAnyOrder(original.id(), typeChanged.id(), optionChanged.id());
    }

    @Test
    public void testCommitFieldIdAllocation() throws Exception {
        SchemaManager manager =
                new FileSystemSchemaManager(LocalFileIO.create(), new Path(tempDir.toString()));
        TableSchema original = manager.createTable(schema);

        TableSchema updated =
                manager.commitChanges(
                        SchemaChange.addColumn("temporary", DataTypes.INT()),
                        SchemaChange.dropColumn("temporary"));

        assertThat(updated.toSchema()).isEqualTo(original.toSchema());
        assertThat(updated.highestFieldId()).isEqualTo(original.highestFieldId() + 1);
        assertThat(updated.id()).isEqualTo(original.id() + 1);
        assertThat(manager.listAllIds()).containsExactlyInAnyOrder(original.id(), updated.id());
    }

    @Test
    public void testCommitSchemaFormatUpgrade() throws Exception {
        SchemaManager manager =
                new FileSystemSchemaManager(LocalFileIO.create(), new Path(tempDir.toString()));
        TableSchema original = TableSchema.create(0, schema);
        Map<String, String> options = new HashMap<>(original.options());
        options.put(CoreOptions.FILE_FORMAT.key(), "parquet");
        TableSchema legacy =
                new TableSchema(
                        TableSchema.CURRENT_VERSION - 1,
                        original.id(),
                        original.fields(),
                        original.highestFieldId(),
                        original.partitionKeys(),
                        original.primaryKeys(),
                        options,
                        original.comment(),
                        1L);
        assertThat(manager.commit(legacy)).isTrue();

        TableSchema updated = manager.commitChanges(Collections.emptyList());

        assertThat(updated.toSchema()).isEqualTo(legacy.toSchema());
        assertThat(updated.version()).isEqualTo(TableSchema.CURRENT_VERSION);
        assertThat(updated.id()).isEqualTo(legacy.id() + 1);
        assertThat(manager.listAllIds()).containsExactlyInAnyOrder(legacy.id(), updated.id());
    }

    @Test
    public void testEmptyChangesRequireExistingTable() {
        SchemaManager manager =
                new FileSystemSchemaManager(LocalFileIO.create(), new Path(tempDir.toString()));

        assertThatThrownBy(() -> manager.commitChanges(Collections.emptyList()))
                .isInstanceOf(Catalog.TableNotExistException.class);
    }

    @ParameterizedTest
    @ValueSource(ints = {2, 9})
    public void testIcebergMetadataRefusesUnsupportedTimestampPrecisions(int precision)
            throws Exception {
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.BUCKET.key(), "-1");
        options.put(IcebergOptions.METADATA_ICEBERG_STORAGE.key(), "table-location");
        Schema nanos =
                new Schema(
                        Arrays.asList(
                                new DataField(0, "id", DataTypes.INT()),
                                new DataField(1, "ts", DataTypes.TIMESTAMP(precision))),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        options,
                        "");

        assertThatThrownBy(() -> retryArtificialException(() -> manager.createTable(nanos)))
                .hasStackTraceContaining("precision from 3 to 6");
    }

    @Test
    public void testIcebergMetadataRefusesUnpublishableTypes() throws Exception {
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.BUCKET.key(), "-1");
        options.put(IcebergOptions.METADATA_ICEBERG_STORAGE.key(), "table-location");

        DataType vector = DataTypes.VECTOR(4, DataTypes.FLOAT());
        assertThatThrownBy(
                        () ->
                                retryArtificialException(
                                        () ->
                                                manager.createTable(
                                                        unpublishableSchema(options, vector))))
                .hasStackTraceContaining("cannot be published as Iceberg metadata");

        Map<String, String> disabled = new HashMap<>(options);
        disabled.remove(IcebergOptions.METADATA_ICEBERG_STORAGE.key());
        assertThatCode(
                        () ->
                                retryArtificialException(
                                        () ->
                                                manager.createTable(
                                                        unpublishableSchema(disabled, vector))))
                .doesNotThrowAnyException();
    }

    @Test
    public void testIcebergMetadataRefusesVariantBelowFormatVersionThree() throws Exception {
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.BUCKET.key(), "-1");
        options.put(IcebergOptions.METADATA_ICEBERG_STORAGE.key(), "table-location");

        assertThatThrownBy(
                        () ->
                                retryArtificialException(
                                        () ->
                                                manager.createTable(
                                                        unpublishableSchema(
                                                                options, DataTypes.VARIANT()))))
                .hasStackTraceContaining("require Iceberg format version 3");

        Map<String, String> formatVersionThree = new HashMap<>(options);
        formatVersionThree.put(IcebergOptions.FORMAT_VERSION.key(), "3");
        assertThatCode(
                        () ->
                                retryArtificialException(
                                        () ->
                                                manager.createTable(
                                                        unpublishableSchema(
                                                                formatVersionThree,
                                                                DataTypes.VARIANT()))))
                .doesNotThrowAnyException();
    }

    @Test
    public void testIcebergMetadataRefusesVariantThroughRestCatalog() throws Exception {
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.BUCKET.key(), "-1");
        options.put(IcebergOptions.METADATA_ICEBERG_STORAGE.key(), "rest-catalog");
        options.put(IcebergOptions.FORMAT_VERSION.key(), "3");

        assertThatThrownBy(
                        () ->
                                retryArtificialException(
                                        () ->
                                                manager.createTable(
                                                        unpublishableSchema(
                                                                options, DataTypes.VARIANT()))))
                .hasStackTraceContaining(
                        "do not support 'metadata.iceberg.storage'='rest-catalog'");
    }

    @Test
    public void testIcebergMetadataRefusesBlobColumns() throws Exception {
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.BUCKET.key(), "-1");
        options.put(CoreOptions.ROW_TRACKING_ENABLED.key(), "true");
        options.put(CoreOptions.DATA_EVOLUTION_ENABLED.key(), "true");
        options.put(IcebergOptions.METADATA_ICEBERG_STORAGE.key(), "table-location");

        assertThatThrownBy(
                        () ->
                                retryArtificialException(
                                        () ->
                                                manager.createTable(
                                                        unpublishableSchema(
                                                                options, DataTypes.BLOB()))))
                .hasStackTraceContaining("cannot be published as Iceberg metadata");
    }

    @Test
    public void testEnableIcebergMetadataValidatesHistoricalUnpublishableTypes() throws Exception {
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.BUCKET.key(), "-1");
        retryArtificialException(
                () ->
                        manager.createTable(
                                unpublishableSchema(
                                        options, DataTypes.VECTOR(4, DataTypes.FLOAT()))));
        retryArtificialException(() -> manager.commitChanges(SchemaChange.dropColumn("payload")));

        assertThatThrownBy(
                        () ->
                                retryArtificialException(
                                        () ->
                                                manager.commitChanges(
                                                        SchemaChange.setOption(
                                                                IcebergOptions
                                                                        .METADATA_ICEBERG_STORAGE
                                                                        .key(),
                                                                "table-location"))))
                .hasStackTraceContaining("cannot be published as Iceberg metadata");
    }

    private Schema unpublishableSchema(Map<String, String> options, DataType type) {
        return new Schema(
                Arrays.asList(
                        new DataField(0, "id", DataTypes.INT()), new DataField(1, "payload", type)),
                Collections.emptyList(),
                Collections.emptyList(),
                options,
                "");
    }

    @Test
    public void testIcebergMetadataAllowsMicrosecondTimestamps() throws Exception {
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.BUCKET.key(), "-1");
        options.put(IcebergOptions.METADATA_ICEBERG_STORAGE.key(), "table-location");
        Schema micros =
                new Schema(
                        Arrays.asList(
                                new DataField(0, "id", DataTypes.INT()),
                                new DataField(1, "ts", DataTypes.TIMESTAMP(6))),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        options,
                        "");

        assertThatCode(() -> retryArtificialException(() -> manager.createTable(micros)))
                .doesNotThrowAnyException();
    }

    @ParameterizedTest
    @ValueSource(ints = {2, 9})
    public void testEnablingIcebergMetadataRefusesUnsupportedTimestampPrecisions(int precision)
            throws Exception {
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.BUCKET.key(), "-1");
        Schema nanos =
                new Schema(
                        Arrays.asList(
                                new DataField(0, "id", DataTypes.INT()),
                                new DataField(1, "ts", DataTypes.TIMESTAMP(precision))),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        options,
                        "");
        retryArtificialException(() -> manager.createTable(nanos));

        assertThatThrownBy(
                        () ->
                                retryArtificialException(
                                        () ->
                                                manager.commitChanges(
                                                        SchemaChange.setOption(
                                                                IcebergOptions
                                                                        .METADATA_ICEBERG_STORAGE
                                                                        .key(),
                                                                "table-location"))))
                .hasStackTraceContaining("precision from 3 to 6");
    }

    @ParameterizedTest
    @ValueSource(ints = {4, 6, 9})
    public void testIcebergMetadataRefusesUnsupportedTimePrecisions(int precision)
            throws Exception {
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.BUCKET.key(), "-1");
        options.put(IcebergOptions.METADATA_ICEBERG_STORAGE.key(), "table-location");

        assertThatThrownBy(
                        () ->
                                retryArtificialException(
                                        () -> manager.createTable(timeSchema(options, precision))))
                .hasStackTraceContaining("precision of 3 or less");

        assertThatCode(
                        () ->
                                retryArtificialException(
                                        () -> manager.createTable(timeSchema(options, 3))))
                .doesNotThrowAnyException();
    }

    private Schema timeSchema(Map<String, String> options, int precision) {
        return new Schema(
                Arrays.asList(
                        new DataField(0, "id", DataTypes.INT()),
                        new DataField(1, "t", DataTypes.TIME(precision))),
                Collections.emptyList(),
                Collections.emptyList(),
                options,
                "");
    }

    @Test
    public void testEnableIcebergMetadataValidatesHistoricalTimePrecisions() throws Exception {
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.BUCKET.key(), "-1");
        Schema micros =
                new Schema(
                        Arrays.asList(
                                new DataField(0, "id", DataTypes.INT()),
                                new DataField(1, "t", DataTypes.TIME(6))),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        options,
                        "");

        retryArtificialException(() -> manager.createTable(micros));
        retryArtificialException(() -> manager.commitChanges(SchemaChange.dropColumn("t")));

        assertThatThrownBy(
                        () ->
                                retryArtificialException(
                                        () ->
                                                manager.commitChanges(
                                                        SchemaChange.setOption(
                                                                IcebergOptions
                                                                        .METADATA_ICEBERG_STORAGE
                                                                        .key(),
                                                                "table-location"))))
                .hasStackTraceContaining("precision of 3 or less");
    }

    @ParameterizedTest
    @ValueSource(ints = {2, 9})
    public void testEnableIcebergMetadataValidatesHistoricalTimestampPrecisions(int precision)
            throws Exception {
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.BUCKET.key(), "-1");
        Schema nanos =
                new Schema(
                        Arrays.asList(
                                new DataField(0, "id", DataTypes.INT()),
                                new DataField(1, "ts", DataTypes.TIMESTAMP(precision))),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        options,
                        "");

        retryArtificialException(() -> manager.createTable(nanos));
        retryArtificialException(() -> manager.commitChanges(SchemaChange.dropColumn("ts")));

        assertThatThrownBy(
                        () ->
                                retryArtificialException(
                                        () ->
                                                manager.commitChanges(
                                                        SchemaChange.setOption(
                                                                IcebergOptions
                                                                        .METADATA_ICEBERG_STORAGE
                                                                        .key(),
                                                                "table-location"))))
                .hasStackTraceContaining("precision from 3 to 6");
    }

    @Test
    public void testEnableIcebergMetadataValidatesHistoricalGeospatialSchemas() throws Exception {
        Map<String, String> geospatialOptions = new HashMap<>();
        geospatialOptions.put(CoreOptions.BUCKET.key(), "-1");
        Schema geospatialSchema =
                new Schema(
                        Arrays.asList(
                                new DataField(0, "id", DataTypes.INT()),
                                new DataField(1, "geom", DataTypes.GEOMETRY())),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        geospatialOptions,
                        "");

        retryArtificialException(() -> manager.createTable(geospatialSchema));
        retryArtificialException(() -> manager.commitChanges(SchemaChange.dropColumn("geom")));

        assertThatThrownBy(
                        () ->
                                retryArtificialException(
                                        () ->
                                                manager.commitChanges(
                                                        SchemaChange.setOption(
                                                                IcebergOptions
                                                                        .METADATA_ICEBERG_STORAGE
                                                                        .key(),
                                                                "table-location"))))
                .hasStackTraceContaining(
                        "Geometry and geography columns require 'metadata.iceberg.format-version'='3'");

        assertThatThrownBy(
                        () ->
                                retryArtificialException(
                                        () ->
                                                manager.commitChanges(
                                                        Arrays.asList(
                                                                SchemaChange.setOption(
                                                                        IcebergOptions
                                                                                .METADATA_ICEBERG_STORAGE
                                                                                .key(),
                                                                        "rest-catalog"),
                                                                SchemaChange.setOption(
                                                                        IcebergOptions
                                                                                .FORMAT_VERSION
                                                                                .key(),
                                                                        "3")))))
                .hasStackTraceContaining(
                        "Geometry and geography columns do not support 'metadata.iceberg.storage'='rest-catalog'");

        assertThatCode(
                        () ->
                                retryArtificialException(
                                        () ->
                                                manager.commitChanges(
                                                        Arrays.asList(
                                                                SchemaChange.setOption(
                                                                        IcebergOptions
                                                                                .METADATA_ICEBERG_STORAGE
                                                                                .key(),
                                                                        "table-location"),
                                                                SchemaChange.setOption(
                                                                        IcebergOptions
                                                                                .FORMAT_VERSION
                                                                                .key(),
                                                                        "3")))))
                .doesNotThrowAnyException();
    }

    @Test
    public void testChangeMapStorageLayoutForExistingField() throws Exception {
        retryArtificialException(() -> manager.createTable(mapStorageLayoutSchema("default")));

        retryArtificialException(
                () ->
                        manager.commitChanges(
                                SchemaChange.setOption(
                                        "fields.metrics.map.storage-layout", "shared-shredding")));
        Optional<TableSchema> sharedShredding = retryArtificialException(() -> manager.latest());
        assertThat(sharedShredding).isPresent();
        assertThat(sharedShredding.get().options())
                .containsEntry("fields.metrics.map.storage-layout", "shared-shredding")
                .containsEntry("fields.metrics.map.shared-shredding.max-columns", "2");

        retryArtificialException(
                () ->
                        manager.commitChanges(
                                SchemaChange.setOption(
                                        "fields.metrics.map.storage-layout", "default")));
        Optional<TableSchema> defaultLayout = retryArtificialException(() -> manager.latest());
        assertThat(defaultLayout).isPresent();
        assertThat(defaultLayout.get().options())
                .containsEntry("fields.metrics.map.storage-layout", "default")
                .containsEntry("fields.metrics.map.shared-shredding.max-columns", "2");
    }

    @ParameterizedTest
    @CsvSource({"sum, true", "sum, false", "product, true", "product, false"})
    public void testRenameColumnWithAggregateOverflowCheck(String function, String failOnOverflow)
            throws Exception {
        String overflowSuffix = "." + function + ".fail-on-overflow";
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("amount", DataTypes.INT())
                        .primaryKey("id")
                        .option("merge-engine", "aggregation")
                        .option("fields.amount.aggregate-function", function)
                        .option("fields.amount" + overflowSuffix, failOnOverflow)
                        .build();
        retryArtificialException(() -> manager.createTable(schema));

        TableSchema renamed =
                retryArtificialException(
                        () -> manager.commitChanges(SchemaChange.renameColumn("amount", "total")));
        assertThat(renamed.options())
                .containsEntry("fields.total.aggregate-function", function)
                .containsEntry("fields.total" + overflowSuffix, failOnOverflow)
                .doesNotContainKeys(
                        "fields.amount.aggregate-function", "fields.amount" + overflowSuffix);
    }

    @Test
    public void testChangeMapStorageLayoutByRenameColumn() throws Exception {
        retryArtificialException(() -> manager.createTable(mapStorageLayoutSchema(null)));

        retryArtificialException(
                () ->
                        manager.commitChanges(
                                Arrays.asList(
                                        SchemaChange.renameColumn("metrics", "renamed_metrics"),
                                        SchemaChange.setOption(
                                                "fields.renamed_metrics.map.storage-layout",
                                                "shared-shredding"))));

        Optional<TableSchema> latest = retryArtificialException(() -> manager.latest());
        assertThat(latest).isPresent();
        assertThat(latest.get().fields().get(1).id()).isEqualTo(1);
        assertThat(latest.get().fields().get(1).name()).isEqualTo("renamed_metrics");
        assertThat(latest.get().options())
                .doesNotContainKey("fields.metrics.map.storage-layout")
                .containsEntry("fields.renamed_metrics.map.storage-layout", "shared-shredding");
    }

    @Test
    public void testRenameAppendColumnWithUnusedSequenceGroupDeleteOption() throws Exception {
        String deleteGroupKey = CoreOptions.PARTIAL_UPDATE_REMOVE_RECORD_ON_SEQUENCE_GROUP.key();
        Schema appendSchema =
                Schema.newBuilder()
                        .column("ts", DataTypes.INT())
                        .option(CoreOptions.BUCKET.key(), "-1")
                        .option(CoreOptions.MERGE_ENGINE.key(), "partial-update")
                        .option(deleteGroupKey, "ts")
                        .build();
        retryArtificialException(() -> manager.createTable(appendSchema));

        TableSchema renamed =
                retryArtificialException(
                        () -> manager.commitChanges(SchemaChange.renameColumn("ts", "a,b")));

        assertThat(renamed.fieldNames()).containsExactly("a,b");
        assertThat(renamed.options()).containsEntry(deleteGroupKey, "ts");
    }

    @ParameterizedTest
    @ValueSource(strings = {"plain", "sequential"})
    public void testRenameColumnKeepsMapStorageLayoutOptions(String placementPolicy)
            throws Exception {
        retryArtificialException(
                () ->
                        manager.createTable(
                                mapStorageLayoutSchema("shared-shredding", placementPolicy)));

        retryArtificialException(
                () -> manager.commitChanges(SchemaChange.renameColumn("metrics", "renamed")));

        Optional<TableSchema> latest = retryArtificialException(() -> manager.latest());
        assertThat(latest.isPresent()).isTrue();
        assertThat(latest.get().options())
                .doesNotContainKeys(
                        "fields.metrics.map.storage-layout",
                        "fields.metrics.map.shared-shredding.max-columns",
                        "fields.metrics.map.shared-shredding.column-placement-policy")
                .containsEntry("fields.renamed.map.storage-layout", "shared-shredding")
                .containsEntry("fields.renamed.map.shared-shredding.max-columns", "2")
                .containsEntry(
                        "fields.renamed.map.shared-shredding.column-placement-policy",
                        placementPolicy);
    }

    private Schema mapStorageLayoutSchema(String layout) {
        return mapStorageLayoutSchema(layout, null);
    }

    private Schema mapStorageLayoutSchema(String layout, String placementPolicy) {
        Map<String, String> options = new HashMap<>();
        if (layout != null) {
            options.put("fields.metrics.map.storage-layout", layout);
            options.put("fields.metrics.map.shared-shredding.max-columns", "2");
        }
        if (placementPolicy != null) {
            options.put(
                    "fields.metrics.map.shared-shredding.column-placement-policy", placementPolicy);
        }
        return new Schema(
                Arrays.asList(
                        new DataField(0, "id", DataTypes.INT()),
                        new DataField(
                                1,
                                "metrics",
                                DataTypes.MAP(DataTypes.STRING().notNull(), DataTypes.BIGINT()))),
                Collections.emptyList(),
                Collections.emptyList(),
                options,
                "");
    }

    @Test
    public void testRejectRenamePrimaryKeyVectorIndexColumn() throws Exception {
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.BUCKET.key(), "1");
        options.put(CoreOptions.DELETION_VECTORS_ENABLED.key(), "true");
        options.put("pk-vector.index.columns", "embedding");
        options.put("fields.embedding.pk-vector.index.type", "ivf-pq");
        Schema schema =
                new Schema(
                        Arrays.asList(
                                new DataField(0, "id", DataTypes.INT().notNull()),
                                new DataField(
                                        1, "embedding", DataTypes.VECTOR(8, DataTypes.FLOAT()))),
                        Collections.emptyList(),
                        Collections.singletonList("id"),
                        options,
                        "");
        SchemaManager manager = new FileSystemSchemaManager(LocalFileIO.create(), path);
        manager.createTable(schema);

        assertThatThrownBy(
                        () ->
                                manager.commitChanges(
                                        SchemaChange.renameColumn(
                                                new String[] {"embedding"}, "renamed_embedding")))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessage("Cannot rename primary-key index column: [embedding]");
    }

    @Test
    public void testRejectRenamePrimaryKeyBTreeIndexColumn() throws Exception {
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.BUCKET.key(), "1");
        options.put(CoreOptions.DELETION_VECTORS_ENABLED.key(), "true");
        options.put(CoreOptions.GLOBAL_INDEX_BTREE_INDEX_COLUMNS.key(), "name");
        Schema schema =
                new Schema(
                        Arrays.asList(
                                new DataField(0, "id", DataTypes.INT().notNull()),
                                new DataField(1, "name", DataTypes.STRING())),
                        Collections.emptyList(),
                        Collections.singletonList("id"),
                        options,
                        "");
        SchemaManager manager = new FileSystemSchemaManager(LocalFileIO.create(), path);
        manager.createTable(schema);

        assertThatThrownBy(
                        () ->
                                manager.commitChanges(
                                        SchemaChange.renameColumn(
                                                new String[] {"name"}, "renamed_name")))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessage("Cannot rename primary-key index column: [name]");
    }

    @Test
    public void testRejectDestructivePrimaryKeyFullTextIndexColumnChanges() throws Exception {
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.BUCKET.key(), "1");
        options.put(CoreOptions.DELETION_VECTORS_ENABLED.key(), "true");
        options.put(CoreOptions.GLOBAL_INDEX_FULL_TEXT_INDEX_COLUMNS.key(), "content");
        Schema schema =
                new Schema(
                        Arrays.asList(
                                new DataField(0, "id", DataTypes.INT().notNull()),
                                new DataField(1, "content", DataTypes.STRING())),
                        Collections.emptyList(),
                        Collections.singletonList("id"),
                        options,
                        "");
        SchemaManager manager = new FileSystemSchemaManager(LocalFileIO.create(), path);
        manager.createTable(schema);

        assertThatThrownBy(
                        () ->
                                manager.commitChanges(
                                        SchemaChange.renameColumn(
                                                new String[] {"content"}, "renamed_content")))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessage("Cannot rename primary-key index column: [content]");
        assertThatThrownBy(() -> manager.commitChanges(SchemaChange.dropColumn("content")))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessage("Cannot drop primary-key index column: [content]");
        assertThatThrownBy(
                        () ->
                                manager.commitChanges(
                                        SchemaChange.updateColumnType("content", DataTypes.INT())))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessage("Cannot update type of primary-key index column: [content]");
    }

    @Test
    public void testRejectDestructivePrimaryKeyFMIndexColumnChanges() throws Exception {
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.BUCKET.key(), "1");
        options.put(CoreOptions.DELETION_VECTORS_ENABLED.key(), "true");
        options.put(CoreOptions.GLOBAL_INDEX_FM_INDEX_COLUMNS.key(), "content");
        Schema schema =
                new Schema(
                        Arrays.asList(
                                new DataField(0, "id", DataTypes.INT().notNull()),
                                new DataField(1, "content", DataTypes.STRING())),
                        Collections.emptyList(),
                        Collections.singletonList("id"),
                        options,
                        "");
        SchemaManager manager = new FileSystemSchemaManager(LocalFileIO.create(), path);
        manager.createTable(schema);

        assertThatThrownBy(
                        () ->
                                manager.commitChanges(
                                        SchemaChange.renameColumn(
                                                new String[] {"content"}, "renamed_content")))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessage("Cannot rename primary-key index column: [content]");
        assertThatThrownBy(() -> manager.commitChanges(SchemaChange.dropColumn("content")))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessage("Cannot drop primary-key index column: [content]");
        assertThatThrownBy(
                        () ->
                                manager.commitChanges(
                                        SchemaChange.updateColumnType("content", DataTypes.INT())))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessage("Cannot update type of primary-key index column: [content]");
    }

    @Test
    public void testRejectDropPrimaryKeyBitmapIndexColumn() throws Exception {
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.BUCKET.key(), "1");
        options.put(CoreOptions.DELETION_VECTORS_ENABLED.key(), "true");
        options.put(CoreOptions.GLOBAL_INDEX_BITMAP_INDEX_COLUMNS.key(), "status");
        Schema schema =
                new Schema(
                        Arrays.asList(
                                new DataField(0, "id", DataTypes.INT().notNull()),
                                new DataField(1, "status", DataTypes.INT())),
                        Collections.emptyList(),
                        Collections.singletonList("id"),
                        options,
                        "");
        SchemaManager manager = new FileSystemSchemaManager(LocalFileIO.create(), path);
        manager.createTable(schema);

        assertThatThrownBy(() -> manager.commitChanges(SchemaChange.dropColumn("status")))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessage("Cannot drop primary-key index column: [status]");
    }

    @Test
    public void testRejectTypeChangeOfPrimaryKeyBitmapIndexColumn() throws Exception {
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.BUCKET.key(), "1");
        options.put(CoreOptions.DELETION_VECTORS_ENABLED.key(), "true");
        options.put(CoreOptions.GLOBAL_INDEX_BITMAP_INDEX_COLUMNS.key(), "status");
        Schema schema =
                new Schema(
                        Arrays.asList(
                                new DataField(0, "id", DataTypes.INT().notNull()),
                                new DataField(1, "status", DataTypes.INT())),
                        Collections.emptyList(),
                        Collections.singletonList("id"),
                        options,
                        "");
        SchemaManager manager = new FileSystemSchemaManager(LocalFileIO.create(), path);
        manager.createTable(schema);

        assertThatThrownBy(
                        () ->
                                manager.commitChanges(
                                        SchemaChange.updateColumnType(
                                                "status", DataTypes.BIGINT())))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessage("Cannot update type of primary-key index column: [status]");
    }

    @Test
    public void testRejectChangeOfPrimaryKeyMultiValueIndexColumn() throws Exception {
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.BUCKET.key(), "1");
        options.put(CoreOptions.DELETION_VECTORS_ENABLED.key(), "true");
        options.put(CoreOptions.GLOBAL_INDEX_MULTIVALUE_INDEX_COLUMNS.key(), "tags");
        Schema schema =
                new Schema(
                        Arrays.asList(
                                new DataField(0, "id", DataTypes.INT().notNull()),
                                new DataField(1, "tags", DataTypes.ARRAY(DataTypes.STRING()))),
                        Collections.emptyList(),
                        Collections.singletonList("id"),
                        options,
                        "");
        SchemaManager manager = new FileSystemSchemaManager(LocalFileIO.create(), path);
        manager.createTable(schema);

        assertThatThrownBy(() -> manager.commitChanges(SchemaChange.dropColumn("tags")))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessage("Cannot drop primary-key index column: [tags]");
        assertThatThrownBy(
                        () ->
                                manager.commitChanges(
                                        SchemaChange.updateColumnType(
                                                "tags", DataTypes.ARRAY(DataTypes.BIGINT()))))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessage("Cannot update type of primary-key index column: [tags]");
    }

    @Test
    public void testResetSequenceGroupForAggregateFunction() throws Exception {
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.MERGE_ENGINE.key(), "partial-update");
        options.put(CoreOptions.BUCKET.key(), "1");
        options.put("fields.f2.aggregate-function", "sum");
        options.put("fields.f3.sequence-group", "f2");
        Schema schema =
                new Schema(
                        rowTypeWithSequenceField.getFields(),
                        partitionKeys,
                        primaryKeys,
                        options,
                        "");

        retryArtificialException(() -> manager.createTable(schema));

        assertThatThrownBy(
                        () ->
                                retryArtificialException(
                                        () ->
                                                manager.commitChanges(
                                                        SchemaChange.removeOption(
                                                                "fields.f3.sequence-group"))))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining(
                        "Must use sequence group for aggregation functions but not found for field f2.");
    }

    @Test
    public void testResetSequenceGroupForLastNonNullAggregateFunction() throws Exception {
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.MERGE_ENGINE.key(), "partial-update");
        options.put(CoreOptions.BUCKET.key(), "1");
        options.put("fields.f2.aggregate-function", "last_non_null_value");
        options.put("fields.f3.sequence-group", "f2");
        Schema schema =
                new Schema(
                        rowTypeWithSequenceField.getFields(),
                        partitionKeys,
                        primaryKeys,
                        options,
                        "");

        retryArtificialException(() -> manager.createTable(schema));
        retryArtificialException(
                () -> manager.commitChanges(SchemaChange.removeOption("fields.f3.sequence-group")));

        Optional<TableSchema> latest = retryArtificialException(() -> manager.latest());
        assertThat(latest.isPresent()).isTrue();
        assertThat(latest.get().options()).doesNotContainKey("fields.f3.sequence-group");
    }

    @Test
    public void testMergeSchemaCommitConflict() throws Exception {
        Path tableRoot = new Path(tempDir.toString(), "merge-conflict");
        FileSystemSchemaManager otherManager =
                new FileSystemSchemaManager(LocalFileIO.create(), tableRoot);
        otherManager.createTable(Schema.newBuilder().column("id", DataTypes.INT()).build());
        LocalFileIO fileIO =
                new LocalFileIO() {
                    @Override
                    public boolean tryToWriteAtomic(Path schemaPath, String content)
                            throws IOException {
                        if (schemaPath.getName().equals("schema-1")) {
                            try {
                                otherManager.commitChanges(
                                        SchemaChange.addColumn("other", DataTypes.INT()));
                            } catch (Exception e) {
                                throw new IOException(e);
                            }
                        }
                        return super.tryToWriteAtomic(schemaPath, content);
                    }
                };
        FileStoreTable table = FileStoreTableFactory.create(fileIO, tableRoot);
        RowType incoming =
                RowType.of(
                        new DataType[] {DataTypes.INT(), DataTypes.STRING()},
                        new String[] {"id", "requested"});

        assertThatThrownBy(() -> table.store().mergeSchema(incoming, false, false, true))
                .isInstanceOf(RuntimeException.class)
                .hasMessage("Failed to commit the schema.")
                .hasRootCauseMessage(
                        "Failed to publish the merged schema. Please retry the operation.");
        assertThat(otherManager.latest().get().fieldNames()).containsExactly("id", "other");
    }

    @Test
    public void testMergeSchemaCommitAndNoOp() throws Exception {
        Path tableRoot = new Path(tempDir.toString(), "merge-no-op");
        FileSystemSchemaManager localManager =
                new FileSystemSchemaManager(LocalFileIO.create(), tableRoot);
        localManager.createTable(Schema.newBuilder().column("id", DataTypes.INT()).build());
        FileStoreTable table = FileStoreTableFactory.create(LocalFileIO.create(), tableRoot);
        RowType incoming =
                RowType.of(
                        new DataType[] {DataTypes.INT(), DataTypes.STRING()},
                        new String[] {"id", "requested"});

        assertThat(table.store().mergeSchema(incoming, false, false, true)).isTrue();
        assertThat(localManager.latest().get().fieldNames()).containsExactly("id", "requested");
        assertThat(table.store().mergeSchema(incoming, false, false, true)).isFalse();
        assertThat(localManager.listAll()).hasSize(2);
    }

    @Test
    public void testConcurrentCommit() throws Exception {
        retryArtificialException(
                () ->
                        manager.createTable(
                                new Schema(
                                        rowType.getFields(),
                                        partitionKeys,
                                        primaryKeys,
                                        Collections.singletonMap("id", "-1"),
                                        "my_comment_4")));

        int threadNumber = ThreadLocalRandom.current().nextInt(3) + 2;
        List<Thread> threads = new ArrayList<>();
        for (int i = 0; i < threadNumber; i++) {
            int id = i;
            threads.add(
                    new Thread(
                            () -> {
                                // sleep to concurrent commit, exclude the effects of thread startup
                                try {
                                    Thread.sleep(100);
                                } catch (InterruptedException e) {
                                    throw new RuntimeException(e);
                                }

                                try {
                                    retryArtificialException(
                                            () ->
                                                    manager.commitChanges(
                                                            SchemaChange.setOption(
                                                                    "id", String.valueOf(id))));
                                } catch (Exception e) {
                                    throw new RuntimeException(e);
                                }
                            }));
        }

        for (Thread thread : threads) {
            thread.start();
        }

        for (Thread thread : threads) {
            thread.join();
        }

        // assert ids
        // use set, possible duplicate committing
        Set<String> ids =
                retryArtificialException(() -> manager.listAll()).stream()
                        .map(schema -> schema.options().get("id"))
                        .collect(Collectors.toSet());
        assertThat(ids)
                .containsExactlyInAnyOrder(
                        IntStream.range(-1, threadNumber)
                                .mapToObj(String::valueOf)
                                .toArray(String[]::new));
    }

    @Test
    public void testPrimaryKeyType() throws Exception {
        final RowType mapPrimaryKeyType =
                RowType.of(
                        new MapType(new IntType(), new BigIntType()),
                        new BigIntType(),
                        new VarCharType());
        final Schema mapPrimaryKeySchema =
                new Schema(mapPrimaryKeyType.getFields(), partitionKeys, primaryKeys, options, "");
        assertThatThrownBy(() -> manager.createTable(mapPrimaryKeySchema))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessage(
                        "The type %s in primary key field %s is unsupported",
                        MapType.class.getSimpleName(), "f0");

        RowType doublePrimaryKeyType =
                RowType.of(new DoubleType(), new BigIntType(), new VarCharType());
        final Schema doublePrimaryKeySchema =
                new Schema(
                        doublePrimaryKeyType.getFields(), partitionKeys, primaryKeys, options, "");

        TableSchema tableSchema =
                retryArtificialException(() -> manager.createTable(doublePrimaryKeySchema));

        Optional<TableSchema> latest = retryArtificialException(() -> manager.latest());

        List<DataField> fields =
                Arrays.asList(
                        new DataField(0, "f0", new org.apache.paimon.types.DoubleType(false)),
                        new DataField(1, "f1", new org.apache.paimon.types.BigIntType(false)),
                        new DataField(2, "f2", new org.apache.paimon.types.VarCharType()));

        assertThat(latest.isPresent()).isTrue();
        assertThat(tableSchema).isEqualTo(latest.get());
        assertThat(tableSchema.fields()).isEqualTo(fields);
        assertThat(tableSchema.partitionKeys()).isEqualTo(partitionKeys);
        assertThat(tableSchema.primaryKeys()).isEqualTo(primaryKeys);
        assertThat(tableSchema.options()).isEqualTo(options);
    }

    @Test
    public void testPartitionType() {
        final RowType mapPrimaryKeyType =
                RowType.of(
                        new MapType(new IntType(), new BigIntType()),
                        new BigIntType(),
                        new VarCharType());
        final Schema mapPartitionSchema =
                new Schema(
                        mapPrimaryKeyType.getFields(),
                        partitionKeys,
                        Collections.emptyList(),
                        options,
                        "");
        assertThatThrownBy(() -> manager.createTable(mapPartitionSchema))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessage(
                        "The type %s in partition field %s is unsupported",
                        MapType.class.getSimpleName(), "f0");
    }

    @Test
    public void testVariantKeyType() {
        final RowType variantType =
                RowType.of(new VariantType(), new BigIntType(), new VarCharType());

        final Schema variantPrimaryKeySchema =
                new Schema(variantType.getFields(), partitionKeys, primaryKeys, options, "");
        assertThatThrownBy(() -> manager.createTable(variantPrimaryKeySchema))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessage(
                        "The type %s in primary key field %s is unsupported",
                        VariantType.class.getSimpleName(), "f0");

        final Schema variantPartitionSchema =
                new Schema(
                        variantType.getFields(),
                        partitionKeys,
                        Collections.emptyList(),
                        options,
                        "");
        assertThatThrownBy(() -> manager.createTable(variantPartitionSchema))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessage(
                        "The type %s in partition field %s is unsupported",
                        VariantType.class.getSimpleName(), "f0");
    }

    @Test
    public void testChangelogTableWithFullCompaction() throws Exception {
        Map<String, String> options = new HashMap<>();
        options.put("key", "value");
        options.put(
                CoreOptions.CHANGELOG_PRODUCER.key(),
                CoreOptions.ChangelogProducer.FULL_COMPACTION.toString());

        final Schema schemaWithPrimaryKeys =
                new Schema(rowType.getFields(), partitionKeys, primaryKeys, options, "");
        retryArtificialException(() -> manager.createTable(schemaWithPrimaryKeys));
    }

    @Test
    public void testDeleteSchemaWithSchemaId() throws Exception {
        Map<String, String> options = new HashMap<>();
        Schema schema =
                new Schema(
                        rowType.getFields(),
                        partitionKeys,
                        primaryKeys,
                        options,
                        "append-only table with primary key");
        // use non-failing manager
        SchemaManager manager = new FileSystemSchemaManager(LocalFileIO.create(), path);
        manager.createTable(schema);
        String schemaContent = manager.latest().get().toString();

        manager.commitChanges(SchemaChange.setOption("aa", "bb"));
        assertThat(manager.latest().get().options().get("aa")).isEqualTo("bb");

        manager.deleteSchema(manager.latest().get().id());
        assertThat(manager.latest().get().toString()).isEqualTo(schemaContent);
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("provideMoveOperations")
    void testApplyMoveOperations(
            String testDisplayName,
            List<DataField> initialFields,
            SchemaChange.Move moveOperation,
            List<String> expectedOrder) {
        List<DataField> fields = new LinkedList<>(initialFields);

        SchemaManager.applyMove(fields, moveOperation);

        for (int i = 0; i < expectedOrder.size(); i++) {
            assertEquals(
                    expectedOrder.get(i),
                    fields.get(i).name(),
                    "Field name mismatch at position: " + i);
        }
    }

    private static Stream<Arguments> provideMoveOperations() {
        List<DataField> originalFields =
                ImmutableList.of(
                        new DataField(0, "f0", DataTypes.INT()),
                        new DataField(1, "f1", DataTypes.BIGINT()),
                        new DataField(2, "f2", DataTypes.STRING()),
                        new DataField(3, "f3", DataTypes.SMALLINT()));

        return Stream.of(
                Arguments.of(
                        "move f2 to FIRST",
                        originalFields,
                        SchemaChange.Move.first("f2"),
                        ImmutableList.of("f2", "f0", "f1", "f3")),
                Arguments.of(
                        "move f0 to LAST",
                        originalFields,
                        SchemaChange.Move.last("f0"),
                        ImmutableList.of("f1", "f2", "f3", "f0")),
                Arguments.of(
                        "move f1 AFTER f2",
                        originalFields,
                        SchemaChange.Move.after("f1", "f2"),
                        ImmutableList.of("f0", "f2", "f1", "f3")),
                Arguments.of(
                        "move f3 AFTER f1",
                        originalFields,
                        SchemaChange.Move.after("f3", "f1"),
                        ImmutableList.of("f0", "f1", "f3", "f2")),
                Arguments.of(
                        "move f2 BEFORE f1",
                        originalFields,
                        SchemaChange.Move.before("f2", "f1"),
                        ImmutableList.of("f0", "f2", "f1", "f3")),
                Arguments.of(
                        "move f2 BEFORE f0",
                        originalFields,
                        SchemaChange.Move.before("f2", "f0"),
                        ImmutableList.of("f2", "f0", "f1", "f3")));
    }

    @Test
    public void testAlterImmutableOptionsOnEmptyTable() throws Exception {
        // create table without primary keys
        Schema schema =
                new Schema(
                        rowType.getFields(),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        options,
                        "");
        Path tableRoot = new Path(tempDir.toString(), "table");
        SchemaManager manager = new FileSystemSchemaManager(LocalFileIO.create(), tableRoot);
        manager.createTable(schema);

        // 'type' is rejected even without snapshots (format tables hold data but create none)
        assertThatThrownBy(
                        () -> manager.commitChanges(SchemaChange.setOption("type", "format-table")))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessage("Change 'type' is not supported yet.");
        assertThatThrownBy(() -> manager.commitChanges(SchemaChange.removeOption("type")))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessage("Change 'type' is not supported yet.");

        // set immutable options and set primary keys
        manager.commitChanges(
                SchemaChange.setOption("primary-key", "f0, f1"),
                SchemaChange.setOption("partition", "f0"),
                SchemaChange.setOption("bucket", "2"),
                SchemaChange.setOption("merge-engine", "first-row"));

        FileStoreTable table = FileStoreTableFactory.create(LocalFileIO.create(), tableRoot);
        assertThat(table.schema().partitionKeys()).containsExactly("f0");
        assertThat(table.schema().primaryKeys()).containsExactly("f0", "f1");

        // read and write data to check that table is really a primary key table with first-row
        // merge engine
        String commitUser = UUID.randomUUID().toString();
        TableWriteImpl<?> write =
                table.newWrite(commitUser).withIOManager(IOManager.create(tempDir + "/io"));
        TableCommitImpl commit = table.newCommit(commitUser);
        write.write(GenericRow.of(1, 10L, BinaryString.fromString("apple")));
        write.write(GenericRow.of(1, 20L, BinaryString.fromString("banana")));
        write.write(GenericRow.of(2, 10L, BinaryString.fromString("cat")));
        write.write(GenericRow.of(2, 20L, BinaryString.fromString("dog")));
        commit.commit(1, write.prepareCommit(false, 1));
        write.write(GenericRow.of(1, 20L, BinaryString.fromString("peach")));
        write.write(GenericRow.of(1, 30L, BinaryString.fromString("mango")));
        write.write(GenericRow.of(2, 20L, BinaryString.fromString("tiger")));
        write.write(GenericRow.of(2, 30L, BinaryString.fromString("wolf")));
        commit.commit(2, write.prepareCommit(false, 2));
        write.close();
        commit.close();

        List<String> actual = new ArrayList<>();
        try (RecordReaderIterator<InternalRow> it =
                new RecordReaderIterator<>(
                        table.newRead().createReader(table.newSnapshotReader().read()))) {
            while (it.hasNext()) {
                InternalRow row = it.next();
                actual.add(
                        String.format(
                                "%s %d %d %s",
                                row.getRowKind().shortString(),
                                row.getInt(0),
                                row.getLong(1),
                                row.getString(2)));
            }
        }
        assertThat(actual)
                .containsExactlyInAnyOrder(
                        "+I 1 10 apple",
                        "+I 1 20 banana",
                        "+I 1 30 mango",
                        "+I 2 10 cat",
                        "+I 2 20 dog",
                        "+I 2 30 wolf");

        // now that table is not empty, we cannot change immutable options
        assertThatThrownBy(
                        () ->
                                manager.commitChanges(
                                        SchemaChange.setOption("merge-engine", "deduplicate")))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessage("Change 'merge-engine' is not supported yet.");

        // flipping the type in place would build a different table kind over the same data
        assertThatThrownBy(
                        () -> manager.commitChanges(SchemaChange.setOption("type", "format-table")))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessage("Change 'type' is not supported yet.");

        // setting the default type explicitly is not a change
        assertThatCode(() -> manager.commitChanges(SchemaChange.setOption("type", "table")))
                .doesNotThrowAnyException();
        assertThatCode(() -> table.copy(Collections.singletonMap("type", "table")))
                .doesNotThrowAnyException();
    }

    @Test
    public void testRejectPartitionNameChangesAfterData() throws Exception {
        // These options are part of the partition directory name. An empty table can still change
        // them; once a snapshot exists the change is rejected and the written files stay readable.
        SchemaManager stringManager =
                createPartitionedTable(
                        "string-part",
                        RowType.of(new IntType(), new VarCharType()),
                        Collections.emptyMap());
        stringManager.commitChanges(
                SchemaChange.setOption("partition.default-name", "null_part"),
                SchemaChange.setOption("partition.legacy-name", "false"));
        assertThat(stringManager.latest().get().options())
                .containsEntry("partition.default-name", "null_part")
                .containsEntry("partition.legacy-name", "false");
        stringManager.commitChanges(
                SchemaChange.removeOption("partition.default-name"),
                SchemaChange.removeOption("partition.legacy-name"));
        assertThat(stringManager.latest().get().options())
                .doesNotContainKey("partition.default-name")
                .doesNotContainKey("partition.legacy-name");

        FileStoreTable stringTable = fileStoreTable(stringManager);
        writeRows(
                stringTable,
                tempDir + "/io-string",
                GenericRow.of(1, null),
                GenericRow.of(2, BinaryString.fromString("a")));

        assertPartitionOptionRejected(
                stringManager, SchemaChange.setOption("partition.default-name", "null_part"));
        assertPartitionOptionRejected(
                stringManager, SchemaChange.removeOption("partition.default-name"));
        assertPartitionOptionRejected(
                stringManager, SchemaChange.setOption("partition.legacy-name", "false"));
        assertPartitionOptionRejected(
                stringManager, SchemaChange.removeOption("partition.legacy-name"));
        assertThat(readRows(stringTable, false)).containsExactlyInAnyOrder("+I 1 null", "+I 2 a");

        // Issue #11459: a DATE partition written with the legacy directory name.
        SchemaManager dateManager =
                createPartitionedTable(
                        "date-part",
                        RowType.of(new IntType(), new DateType()),
                        Collections.emptyMap());
        FileStoreTable dateTable = fileStoreTable(dateManager);
        int epochDay = DateTimeUtils.toInternal(LocalDate.of(2024, 1, 1));
        writeRows(dateTable, tempDir + "/io-date", GenericRow.of(1, epochDay));
        assertPartitionOptionRejected(
                dateManager, SchemaChange.setOption("partition.legacy-name", "false"));
        assertPartitionOptionRejected(
                dateManager, SchemaChange.removeOption("partition.legacy-name"));
        assertThat(readRows(dateTable, true)).containsExactly("+I 1 " + epochDay);

        // Restating the stored value is not a change. Resetting or replacing it is.
        Map<String, String> namedOptions = new HashMap<>();
        namedOptions.put("partition.default-name", "null_part");
        namedOptions.put("partition.legacy-name", "false");
        SchemaManager namedManager =
                createPartitionedTable(
                        "named-part", RowType.of(new IntType(), new VarCharType()), namedOptions);
        FileStoreTable namedTable = fileStoreTable(namedManager);
        writeRows(namedTable, tempDir + "/io-named", GenericRow.of(1, null));
        assertThatCode(
                        () ->
                                namedManager.commitChanges(
                                        SchemaChange.setOption(
                                                "partition.default-name", "null_part"),
                                        SchemaChange.setOption("partition.legacy-name", "false")))
                .doesNotThrowAnyException();
        assertPartitionOptionRejected(
                namedManager, SchemaChange.setOption("partition.default-name", "other"));
        assertPartitionOptionRejected(
                namedManager, SchemaChange.removeOption("partition.default-name"));
        assertPartitionOptionRejected(
                namedManager, SchemaChange.setOption("partition.legacy-name", "true"));
        assertPartitionOptionRejected(
                namedManager, SchemaChange.removeOption("partition.legacy-name"));
        assertThat(namedManager.latest().get().options())
                .containsEntry("partition.default-name", "null_part")
                .containsEntry("partition.legacy-name", "false");
        assertThat(readRows(namedTable, false)).containsExactly("+I 1 null");
    }

    private SchemaManager createPartitionedTable(
            String name, RowType rowType, Map<String, String> options) throws Exception {
        Path tableRoot = new Path(tempDir.toString(), name);
        SchemaManager schemaManager = new FileSystemSchemaManager(LocalFileIO.create(), tableRoot);
        schemaManager.createTable(
                new Schema(
                        rowType.getFields(),
                        Collections.singletonList("f1"),
                        Collections.emptyList(),
                        options,
                        ""));
        return schemaManager;
    }

    private static FileStoreTable fileStoreTable(SchemaManager schemaManager) {
        return FileStoreTableFactory.create(
                LocalFileIO.create(), schemaManager.schemaDirectory().getParent());
    }

    private static void writeRows(FileStoreTable table, String ioDir, InternalRow... rows)
            throws Exception {
        String commitUser = UUID.randomUUID().toString();
        TableWriteImpl<?> write = table.newWrite(commitUser).withIOManager(IOManager.create(ioDir));
        TableCommitImpl commit = table.newCommit(commitUser);
        for (InternalRow row : rows) {
            write.write(row);
        }
        commit.commit(1, write.prepareCommit(false, 1));
        write.close();
        commit.close();
    }

    private static List<String> readRows(FileStoreTable table, boolean datePartition)
            throws Exception {
        List<String> actual = new ArrayList<>();
        try (RecordReaderIterator<InternalRow> iterator =
                new RecordReaderIterator<>(
                        table.newRead().createReader(table.newSnapshotReader().read()))) {
            appendFormattedRows(actual, iterator, datePartition);
        }
        return actual;
    }

    private static List<String> readRowsViaBatchScan(FileStoreTable table, boolean datePartition)
            throws Exception {
        List<String> actual = new ArrayList<>();
        org.apache.paimon.table.source.TableScan.Plan plan =
                table.newReadBuilder().newScan().plan();
        try (RecordReaderIterator<InternalRow> iterator =
                new RecordReaderIterator<>(table.newRead().createReader(plan))) {
            appendFormattedRows(actual, iterator, datePartition);
        }
        return actual;
    }

    private static void appendFormattedRows(
            List<String> actual, RecordReaderIterator<InternalRow> iterator, boolean datePartition)
            throws Exception {
        while (iterator.hasNext()) {
            InternalRow row = iterator.next();
            String value;
            if (row.isNullAt(1)) {
                value = "null";
            } else if (datePartition) {
                value = String.valueOf(row.getInt(1));
            } else {
                value = row.getString(1).toString();
            }
            actual.add(
                    String.format(
                            "%s %d %s", row.getRowKind().shortString(), row.getInt(0), value));
        }
    }

    private static void assertPartitionOptionRejected(
            SchemaManager schemaManager, SchemaChange change) {
        String key =
                change instanceof SchemaChange.SetOption
                        ? ((SchemaChange.SetOption) change).key()
                        : ((SchemaChange.RemoveOption) change).key();
        assertThatThrownBy(() -> schemaManager.commitChanges(change))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessage("Change '" + key + "' is not supported yet.");
    }

    @Test
    public void testRejectStalePartitionLayoutCommit() throws Exception {
        // A writer opened before ALTER still names directories with the old layout. That commit
        // must fail before a snapshot is published, for both partition options.
        assertStaleLayoutCommitRejected(
                "string-stale",
                RowType.of(new IntType(), new VarCharType()),
                GenericRow.of(1, null),
                SchemaChange.setOption("partition.default-name", "EMPTY"),
                false);
        assertStaleLayoutCommitRejected(
                "date-stale",
                RowType.of(new IntType(), new DateType()),
                GenericRow.of(1, DateTimeUtils.toInternal(LocalDate.of(1970, 1, 2))),
                SchemaChange.setOption("partition.legacy-name", "false"),
                true);
    }

    @Test
    public void testRestorePartitionLayoutWhenLiveFilesAlreadyUseIt() throws Exception {
        // An older client can commit a schema the new guard would have rejected. Restoring the
        // layout already used by every live file is allowed; any other layout stays rejected.
        SchemaManager stringManager =
                createPartitionedTable(
                        "string-restore",
                        RowType.of(new IntType(), new VarCharType()),
                        Collections.emptyMap());
        writeRows(
                fileStoreTable(stringManager),
                tempDir + "/io-string-restore",
                GenericRow.of(1, null));
        Map<String, String> emptyName = new HashMap<>(stringManager.latest().get().options());
        emptyName.put("partition.default-name", "EMPTY");
        commitSchemaBypassingChecks(stringManager, emptyName);
        assertThatThrownBy(() -> readRows(fileStoreTable(stringManager), false))
                .hasStackTraceContaining("EMPTY");
        assertPartitionOptionRejected(
                stringManager, SchemaChange.setOption("partition.default-name", "other"));
        stringManager.commitChanges(SchemaChange.removeOption("partition.default-name"));
        assertThat(readRows(fileStoreTable(stringManager), false)).containsExactly("+I 1 null");

        SchemaManager dateManager =
                createPartitionedTable(
                        "date-restore",
                        RowType.of(new IntType(), new DateType()),
                        Collections.emptyMap());
        int epochDay = DateTimeUtils.toInternal(LocalDate.of(1970, 1, 2));
        writeRows(
                fileStoreTable(dateManager),
                tempDir + "/io-date-restore",
                GenericRow.of(1, epochDay));
        Map<String, String> castNames = new HashMap<>(dateManager.latest().get().options());
        castNames.put("partition.legacy-name", "false");
        commitSchemaBypassingChecks(dateManager, castNames);
        assertThatThrownBy(() -> readRows(fileStoreTable(dateManager), true))
                .hasStackTraceContaining("1970-01-02");
        assertThatCode(
                        () ->
                                dateManager.commitChanges(
                                        SchemaChange.setOption("partition.legacy-name", "false")))
                .doesNotThrowAnyException();
        dateManager.commitChanges(SchemaChange.setOption("partition.legacy-name", "true"));
        assertThat(readRows(fileStoreTable(dateManager), true)).containsExactly("+I 1 " + epochDay);
    }

    @Test
    public void testCopyRestatesEffectivePartitionDefaults() throws Exception {
        SchemaManager manager =
                createPartitionedTable(
                        "copy-defaults",
                        RowType.of(new IntType(), new VarCharType()),
                        Collections.emptyMap());
        FileStoreTable empty = fileStoreTable(manager);
        Map<String, String> restated = new HashMap<>();
        restated.put("partition.default-name", "__DEFAULT_PARTITION__");
        restated.put("partition.legacy-name", "true");
        assertThatCode(() -> empty.copy(restated)).doesNotThrowAnyException();
        assertThatCode(() -> empty.copy(Collections.singletonMap("partition.legacy-name", "TRUE")))
                .doesNotThrowAnyException();

        writeRows(empty, tempDir + "/io-copy-defaults", GenericRow.of(1, null));
        FileStoreTable copied = empty.copy(restated);
        assertThat(readRows(copied, false)).containsExactly("+I 1 null");
        assertThatCode(
                        () ->
                                manager.commitChanges(
                                        SchemaChange.setOption(
                                                "partition.default-name", "__DEFAULT_PARTITION__"),
                                        SchemaChange.setOption("partition.legacy-name", "TRUE")))
                .doesNotThrowAnyException();
        assertThatThrownBy(
                        () ->
                                empty.copy(
                                        Collections.singletonMap(
                                                "partition.default-name", "EMPTY")))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessage("Change 'partition.default-name' is not supported yet.");
        assertThatThrownBy(
                        () ->
                                empty.copy(
                                        Collections.singletonMap("partition.legacy-name", "false")))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessage("Change 'partition.legacy-name' is not supported yet.");
    }

    @Test
    public void testPublicationLockSerializesAlterWithFirstSnapshot() throws Exception {
        Path warehouse = new Path(tempDir.toString(), "publication-warehouse");
        LocalFileIO fileIO = LocalFileIO.create();
        FileSystemCatalog catalog = new FileSystemCatalog(fileIO, warehouse);
        catalog.createDatabase("db", false);
        Identifier identifier = Identifier.create("db", "first_snapshot_lock");
        catalog.createTable(
                identifier,
                new Schema(
                        RowType.of(new IntType(), new VarCharType()).getFields(),
                        Collections.singletonList("f1"),
                        Collections.emptyList(),
                        Collections.emptyMap(),
                        ""),
                false);
        Path tablePath = catalog.getTableLocation(identifier);
        CountDownLatch publicationStarted = new CountDownLatch(1);
        CountDownLatch releasePublication = new CountDownLatch(1);
        CountDownLatch alterEntered = new CountDownLatch(1);
        LocalFileIO pausingFileIO =
                new LocalFileIO() {
                    @Override
                    public boolean tryToWriteAtomic(Path path, String content) throws IOException {
                        if (path.getName().equals("snapshot-1")) {
                            publicationStarted.countDown();
                            try {
                                if (!releasePublication.await(30, TimeUnit.SECONDS)) {
                                    throw new IOException(
                                            "Timed out waiting to release publication");
                                }
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                                throw new IOException("Publication paused", e);
                            }
                        }
                        return super.tryToWriteAtomic(path, content);
                    }
                };
        // Share one FileIO so catalog alters and commits coordinate on the same lock file.
        final FileSystemCatalog pausingCatalog = new FileSystemCatalog(pausingFileIO, warehouse);
        FileStoreTable writer = (FileStoreTable) pausingCatalog.getTable(identifier);
        String commitUser = UUID.randomUUID().toString();
        AtomicReference<Exception> alterFailure = new AtomicReference<>();
        Thread writerThread =
                new Thread(
                        () -> {
                            try (TableWriteImpl<?> write =
                                            writer.newWrite(commitUser)
                                                    .withIOManager(
                                                            IOManager.create(
                                                                    tempDir + "/pub-lock-write"));
                                    TableCommitImpl commit = writer.newCommit(commitUser)) {
                                write.write(GenericRow.of(1, null));
                                commit.commit(1, write.prepareCommit(false, 1));
                            } catch (Exception e) {
                                throw new RuntimeException(e);
                            }
                        });
        Thread alterThread =
                new Thread(
                        () -> {
                            try {
                                assertThat(publicationStarted.await(30, TimeUnit.SECONDS)).isTrue();
                                alterEntered.countDown();
                                pausingCatalog.alterTable(
                                        identifier,
                                        Collections.singletonList(
                                                SchemaChange.setOption(
                                                        "partition.default-name", "EMPTY")),
                                        false);
                            } catch (Exception e) {
                                alterFailure.set(e);
                            }
                        });
        writerThread.start();
        alterThread.start();
        assertThat(publicationStarted.await(30, TimeUnit.SECONDS)).isTrue();
        assertThat(alterEntered.await(30, TimeUnit.SECONDS)).isTrue();
        assertThat(alterThread.isAlive()).isTrue();
        releasePublication.countDown();
        writerThread.join(TimeUnit.SECONDS.toMillis(30));
        alterThread.join(TimeUnit.SECONDS.toMillis(30));
        assertThat(alterFailure.get()).isInstanceOf(UnsupportedOperationException.class);
        FileStoreTable published = (FileStoreTable) pausingCatalog.getTable(identifier);
        assertThat(published.options()).doesNotContainEntry("partition.default-name", "EMPTY");
        assertThat(readRows(published, false)).containsExactly("+I 1 null");
        java.nio.file.Path tableDir = pausingFileIO.toFile(tablePath).toPath();
        try (java.util.stream.Stream<java.nio.file.Path> paths = Files.walk(tableDir)) {
            List<String> relative =
                    paths.filter(Files::isRegularFile)
                            .map(tableDir::relativize)
                            .map(java.nio.file.Path::toString)
                            .collect(Collectors.toList());
            assertThat(relative).anyMatch(p -> p.contains("__DEFAULT_PARTITION__"));
            assertThat(relative).noneMatch(p -> p.contains("f1=EMPTY"));
        }
        assertThat(
                        TablePublicationLock.crossProcessPublicationLockAvailable(
                                pausingFileIO, tablePath))
                .isTrue();
    }

    @Test
    public void testRejectPartitionLayoutAlterDuringSecondSnapshotWithoutCrossProcessLock()
            throws Exception {
        Path warehouse = new Path(tempDir.toUri().toString(), "hadoop-layout-race");
        CatalogContext hadoopContext = CatalogContext.create(new Options());
        HadoopFileIO writerFileIO = new HadoopFileIO(warehouse);
        writerFileIO.configure(hadoopContext);
        HadoopFileIO alterFileIO = new HadoopFileIO(warehouse);
        alterFileIO.configure(hadoopContext);
        assertThat(
                        TablePublicationLock.crossProcessPublicationLockAvailable(
                                writerFileIO, warehouse))
                .isFalse();

        FileSystemCatalog writerCatalog = new FileSystemCatalog(writerFileIO, warehouse);
        writerCatalog.createDatabase("db", false);
        Identifier identifier = Identifier.create("db", "layout_race");
        writerCatalog.createTable(
                identifier,
                new Schema(
                        RowType.of(new IntType(), new VarCharType()).getFields(),
                        Collections.singletonList("f1"),
                        Collections.emptyList(),
                        Collections.emptyMap(),
                        ""),
                false);
        FileStoreTable table = (FileStoreTable) writerCatalog.getTable(identifier);
        writeRows(
                table,
                tempDir + "/hadoop-layout-race-1",
                GenericRow.of(1, BinaryString.fromString("a")));

        CountDownLatch publicationStarted = new CountDownLatch(1);
        CountDownLatch releasePublication = new CountDownLatch(1);
        CountDownLatch alterEntered = new CountDownLatch(1);
        HadoopFileIO pausingWriter =
                new HadoopFileIO(warehouse) {
                    {
                        configure(hadoopContext);
                    }

                    @Override
                    public boolean tryToWriteAtomic(Path path, String content)
                            throws IOException {
                        if (path.getName().equals("snapshot-2")) {
                            publicationStarted.countDown();
                            try {
                                if (!releasePublication.await(30, TimeUnit.SECONDS)) {
                                    throw new IOException(
                                            "Timed out waiting to release publication");
                                }
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                                throw new IOException("Publication paused", e);
                            }
                        }
                        return super.tryToWriteAtomic(path, content);
                    }
                };
        FileSystemCatalog pausingCatalog = new FileSystemCatalog(pausingWriter, warehouse);
        FileSystemCatalog alterCatalog = new FileSystemCatalog(alterFileIO, warehouse);
        FileStoreTable writer = (FileStoreTable) pausingCatalog.getTable(identifier);
        String commitUser = UUID.randomUUID().toString();
        AtomicReference<Exception> alterFailure = new AtomicReference<>();
        Thread writerThread =
                new Thread(
                        () -> {
                            try (TableWriteImpl<?> write =
                                            writer.newWrite(commitUser)
                                                    .withIOManager(
                                                            IOManager.create(
                                                                    tempDir
                                                                            + "/hadoop-layout-race-2"));
                                    TableCommitImpl commit = writer.newCommit(commitUser)) {
                                write.write(GenericRow.of(2, BinaryString.fromString("b")));
                                commit.commit(2, write.prepareCommit(false, 2));
                            } catch (Exception e) {
                                throw new RuntimeException(e);
                            }
                        });
        Thread alterThread =
                new Thread(
                        () -> {
                            try {
                                assertThat(publicationStarted.await(30, TimeUnit.SECONDS)).isTrue();
                                alterEntered.countDown();
                                alterCatalog.alterTable(
                                        identifier,
                                        Collections.singletonList(
                                                SchemaChange.setOption(
                                                        "partition.default-name", "EMPTY")),
                                        false);
                            } catch (Exception e) {
                                alterFailure.set(e);
                            }
                        });
        writerThread.start();
        alterThread.start();
        assertThat(publicationStarted.await(30, TimeUnit.SECONDS)).isTrue();
        assertThat(alterEntered.await(30, TimeUnit.SECONDS)).isTrue();
        assertThat(alterThread.isAlive()).isTrue();
        releasePublication.countDown();
        writerThread.join(TimeUnit.SECONDS.toMillis(30));
        alterThread.join(TimeUnit.SECONDS.toMillis(30));
        assertThat(alterFailure.get()).isInstanceOf(UnsupportedOperationException.class);
        assertThat(alterFailure.get().getMessage()).contains("publication lock");
        FileStoreTable published = (FileStoreTable) alterCatalog.getTable(identifier);
        assertThat(published.options()).doesNotContainEntry("partition.default-name", "EMPTY");
        assertThat(readRows(published, false))
                .containsExactlyInAnyOrder("+I 1 a", "+I 2 b");
        assertThat(published.snapshotManager().latestSnapshot().id()).isEqualTo(2);
    }

    @Test
    public void testResetRejectedWhenTaggedSnapshotHasDifferentLiveFiles() throws Exception {
        Map<String, String> options = new HashMap<>();
        options.put("partition.default-name", "EMPTY");
        SchemaManager manager =
                createPartitionedTable(
                        "tagged-overwrite", RowType.of(new IntType(), new VarCharType()), options);
        FileStoreTable table = fileStoreTable(manager);
        writeRows(table, tempDir + "/tag-overwrite-1", GenericRow.of(1, null));
        table.createTag("keep", 1);

        Map<String, String> standardName = new HashMap<>(manager.latest().get().options());
        standardName.put("partition.default-name", "__DEFAULT_PARTITION__");
        commitSchemaBypassingChecks(manager, standardName);

        BatchWriteBuilder overwrite =
                fileStoreTable(manager).newBatchWriteBuilder().withOverwrite();
        try (BatchTableWrite write = overwrite.newWrite();
                BatchTableCommit commit = overwrite.newCommit()) {
            write.write(GenericRow.of(2, null));
            commit.commit(write.prepareCommit());
        }

        Map<String, String> emptyAgain = new HashMap<>(manager.latest().get().options());
        emptyAgain.put("partition.default-name", "EMPTY");
        commitSchemaBypassingChecks(manager, emptyAgain);

        assertThat(
                        readRowsViaBatchScan(
                                fileStoreTable(manager)
                                        .copy(
                                                Collections.singletonMap(
                                                        CoreOptions.SCAN_TAG_NAME.key(), "keep")),
                                false))
                .containsExactly("+I 1 null");

        assertPartitionOptionRejected(manager, SchemaChange.removeOption("partition.default-name"));
    }

    @Test
    public void testResetRejectedWhenRetainedTagWouldBreak() throws Exception {
        Map<String, String> options = new HashMap<>();
        options.put("partition.default-name", "EMPTY");
        SchemaManager manager =
                createPartitionedTable(
                        "retained-tag", RowType.of(new IntType(), new VarCharType()), options);
        FileStoreTable table = fileStoreTable(manager);
        writeRows(table, tempDir + "/io-retained-tag", GenericRow.of(1, null));
        table.createTag("keep", 1);

        Map<String, String> standardName = new HashMap<>(manager.latest().get().options());
        standardName.put("partition.default-name", "__DEFAULT_PARTITION__");
        commitSchemaBypassingChecks(manager, standardName);
        writeRows(fileStoreTable(manager), tempDir + "/io-retained-tag-2", GenericRow.of(2, null));

        Map<String, String> emptyAgain = new HashMap<>(manager.latest().get().options());
        emptyAgain.put("partition.default-name", "EMPTY");
        commitSchemaBypassingChecks(manager, emptyAgain);

        assertThat(
                        readRowsViaBatchScan(
                                fileStoreTable(manager)
                                        .copy(
                                                Collections.singletonMap(
                                                        CoreOptions.SCAN_TAG_NAME.key(), "keep")),
                                false))
                .containsExactly("+I 1 null");

        assertPartitionOptionRejected(manager, SchemaChange.removeOption("partition.default-name"));
    }

    @Test
    public void testResetAllowsSamePhysicalPathUnderDifferentOptions() throws Exception {
        SchemaManager manager =
                createPartitionedTable(
                        "same-physical-path",
                        RowType.of(new IntType(), new VarCharType()),
                        Collections.emptyMap());
        FileStoreTable table = fileStoreTable(manager);
        writeRows(table, tempDir + "/io-same-path", GenericRow.of(1, null));
        Map<String, String> emptyName = new HashMap<>(manager.latest().get().options());
        emptyName.put("partition.default-name", "EMPTY");
        commitSchemaBypassingChecks(manager, emptyName);
        // Append only the non-default partition row after diverging. Re-writing null would place a
        // second null file under the EMPTY layout while snapshot 1 still uses the default name, so
        // RESET would correctly fail rather than exercise the same-physical-path repair path.
        writeRows(
                fileStoreTable(manager),
                tempDir + "/io-same-path-2",
                GenericRow.of(2, BinaryString.fromString("a")));
        manager.commitChanges(SchemaChange.removeOption("partition.default-name"));
        assertThat(readRows(fileStoreTable(manager), false))
                .containsExactlyInAnyOrder("+I 1 null", "+I 2 a");
    }

    private void assertStaleLayoutCommitRejected(
            String name,
            RowType rowType,
            InternalRow row,
            SchemaChange change,
            boolean datePartition)
            throws Exception {
        SchemaManager manager = createPartitionedTable(name, rowType, Collections.emptyMap());
        FileStoreTable table = fileStoreTable(manager);
        String commitUser = UUID.randomUUID().toString();
        TableWriteImpl<?> write =
                table.newWrite(commitUser).withIOManager(IOManager.create(tempDir + "/" + name));
        TableCommitImpl commit = table.newCommit(commitUser);
        try {
            write.write(row);
            manager.commitChanges(change);
            assertThatThrownBy(() -> commit.commit(1, write.prepareCommit(false, 1)))
                    .isInstanceOf(IllegalStateException.class)
                    .hasMessageContaining("Cannot commit files written with partition layout");
            assertThat(table.snapshotManager().latestSnapshot()).isNull();
        } finally {
            write.close();
            commit.close();
        }
        FileStoreTable refreshed = fileStoreTable(manager);
        writeRows(refreshed, tempDir + "/" + name + "-new", row);
        assertThat(readRows(refreshed, datePartition)).hasSize(1);
    }

    private static void commitSchemaBypassingChecks(
            SchemaManager manager, Map<String, String> options) throws Exception {
        TableSchema current = manager.latest().get();
        TableSchema diverged =
                new TableSchema(
                        current.version(),
                        current.id() + 1,
                        current.fields(),
                        current.highestFieldId(),
                        current.partitionKeys(),
                        current.primaryKeys(),
                        new HashMap<>(options),
                        current.comment(),
                        current.timeMillis());
        assertThat(manager.commit(diverged)).isTrue();
    }

    @Test
    public void testCopyWithPrimaryKeyInOptions() throws Exception {
        // Table created with primary-key in options — normalizePrimaryKeys strips it from the
        // options map and stores it in the dedicated primaryKeys field. When the same value
        // reappears in dynamicOptions (e.g. Spark 4.x merging Table.properties() into scan
        // options), the immutability check should recognize it hasn't actually changed.
        Map<String, String> tableOptions = new HashMap<>();
        tableOptions.put("primary-key", "f0,f1");
        Schema schema =
                new Schema(
                        rowType.getFields(),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        tableOptions,
                        "");
        Path tableRoot = new Path(tempDir.toString(), "table");
        SchemaManager manager = new FileSystemSchemaManager(LocalFileIO.create(), tableRoot);
        manager.createTable(schema);

        FileStoreTable table = FileStoreTableFactory.create(LocalFileIO.create(), tableRoot);
        FileStoreTable copied = table.copy(Collections.singletonMap("primary-key", "f0,f1"));
        assertThatCode(() -> copied.schema().toSchema()).doesNotThrowAnyException();
        assertThat(copied.schema().options()).doesNotContainKey("primary-key");
        assertThat(
                        SchemaManager.isUnchangedNormalizedKey(
                                "primary-key", null, null, copied.schema()))
                .isFalse();
    }

    @Test
    public void testIsUnchangedNormalizedKeyWithKeyLists() {
        List<String> primaryKeys = Arrays.asList("f0", "f1");
        List<String> partitionKeys = Collections.singletonList("f0");
        // an explicit type equal to the default is not a change
        assertThat(
                        SchemaManager.isUnchangedNormalizedKey(
                                "type",
                                null,
                                CoreOptions.TYPE.defaultValue().toString(),
                                primaryKeys,
                                partitionKeys))
                .isTrue();
        // default type matched case-insensitively
        assertThat(
                        SchemaManager.isUnchangedNormalizedKey(
                                "type", null, "TABLE", primaryKeys, partitionKeys))
                .isTrue();
        // a different type is a real change
        assertThat(
                        SchemaManager.isUnchangedNormalizedKey(
                                "type", null, "format-table", primaryKeys, partitionKeys))
                .isFalse();
        // primary-key / partition restated with the same normalized value are no-ops
        assertThat(
                        SchemaManager.isUnchangedNormalizedKey(
                                "primary-key", null, "f0, f1", primaryKeys, partitionKeys))
                .isTrue();
        assertThat(
                        SchemaManager.isUnchangedNormalizedKey(
                                "partition", null, "f0", primaryKeys, partitionKeys))
                .isTrue();
        // an explicitly stored type restated with different case is still a no-op
        assertThat(
                        SchemaManager.isUnchangedNormalizedKey(
                                "type", "table", "TABLE", primaryKeys, partitionKeys))
                .isTrue();
        assertThat(
                        SchemaManager.isUnchangedNormalizedKey(
                                "type", "format-table", "FORMAT-TABLE", primaryKeys, partitionKeys))
                .isTrue();
        // a genuinely different explicit type is a real change
        assertThat(
                        SchemaManager.isUnchangedNormalizedKey(
                                "type", "table", "format-table", primaryKeys, partitionKeys))
                .isFalse();
        // non-type keys with a non-null old value are treated as changes
        assertThat(
                        SchemaManager.isUnchangedNormalizedKey(
                                "primary-key", "f0", "f0,f1", primaryKeys, partitionKeys))
                .isFalse();
    }

    @Test
    public void testAlterUnchangedNormalizedOptionsOnNonEmptyTable() throws Exception {
        Map<String, String> tableOptions = new HashMap<>();
        tableOptions.put("primary-key", "f0,f1");
        tableOptions.put("partition", "f0");
        tableOptions.put("bucket", "1");
        Schema schema =
                new Schema(
                        rowType.getFields(),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        tableOptions,
                        "");
        Path tableRoot = new Path(tempDir.toString(), "table");
        SchemaManager manager = new FileSystemSchemaManager(LocalFileIO.create(), tableRoot);
        manager.createTable(schema);

        FileStoreTable table = FileStoreTableFactory.create(LocalFileIO.create(), tableRoot);
        String commitUser = UUID.randomUUID().toString();
        TableWriteImpl<?> write =
                table.newWrite(commitUser).withIOManager(IOManager.create(tempDir + "/io"));
        TableCommitImpl commit = table.newCommit(commitUser);
        write.write(GenericRow.of(1, 10L, BinaryString.fromString("apple")));
        commit.commit(1, write.prepareCommit(false, 1));
        write.close();
        commit.close();

        TableSchema latest =
                manager.commitChanges(
                        SchemaChange.setOption("primary-key", "f0,f1"),
                        SchemaChange.setOption("partition", "f0"));
        assertThat(latest.primaryKeys()).containsExactly("f0", "f1");
        assertThat(latest.partitionKeys()).containsExactly("f0");
        assertThat(latest.options()).doesNotContainKeys("primary-key", "partition");
        assertThatCode(latest::toSchema).doesNotThrowAnyException();
    }

    @Test
    public void testDropPrimaryKeyOnEmptyTable() throws Exception {
        Path tableRoot = new Path(tempDir.toString(), "table");
        SchemaManager manager = new FileSystemSchemaManager(LocalFileIO.create(), tableRoot);
        manager.createTable(schema);

        // drop primary keys on empty table should succeed
        manager.commitChanges(SchemaChange.dropPrimaryKey());

        FileStoreTable table = FileStoreTableFactory.create(LocalFileIO.create(), tableRoot);
        assertThat(table.schema().primaryKeys()).isEmpty();
    }

    @Test
    public void testDropPrimaryKeyOnNonEmptyTable() throws Exception {
        Map<String, String> tableOptions = new HashMap<>(options);
        tableOptions.put("bucket", "1");
        Schema pkSchema =
                new Schema(
                        rowType.getFields(),
                        Collections.emptyList(),
                        primaryKeys,
                        tableOptions,
                        "");
        Path tableRoot = new Path(tempDir.toString(), "table");
        SchemaManager manager = new FileSystemSchemaManager(LocalFileIO.create(), tableRoot);
        manager.createTable(pkSchema);

        // write data to create a snapshot
        FileStoreTable table = FileStoreTableFactory.create(LocalFileIO.create(), tableRoot);
        String commitUser = UUID.randomUUID().toString();
        TableWriteImpl<?> write =
                table.newWrite(commitUser).withIOManager(IOManager.create(tempDir + "/io"));
        TableCommitImpl commit = table.newCommit(commitUser);
        write.write(GenericRow.of(1, 10L, BinaryString.fromString("apple")));
        commit.commit(1, write.prepareCommit(false, 1));
        write.close();
        commit.close();

        // drop primary keys on non-empty table should fail
        assertThatThrownBy(() -> manager.commitChanges(SchemaChange.dropPrimaryKey()))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessage("Cannot drop primary keys on a non-empty table.");
    }

    @Test
    public void testAddAndDropNestedColumns() throws Exception {
        RowType innerType =
                RowType.of(
                        new DataField(4, "f1", DataTypes.INT()),
                        new DataField(5, "f2", DataTypes.BIGINT()));
        RowType middleType =
                RowType.of(
                        new DataField(2, "f1", DataTypes.STRING()),
                        new DataField(3, "f2", innerType));
        RowType outerType =
                RowType.of(
                        new DataField(0, "k", DataTypes.INT()), new DataField(1, "v", middleType));

        Schema schema =
                new Schema(
                        outerType.getFields(),
                        Collections.singletonList("k"),
                        Collections.emptyList(),
                        new HashMap<>(),
                        "");
        SchemaManager manager = new FileSystemSchemaManager(LocalFileIO.create(), path);
        manager.createTable(schema);

        SchemaChange addColumn =
                SchemaChange.addColumn(
                        new String[] {"v", "f2", "f3"},
                        DataTypes.STRING(),
                        "",
                        SchemaChange.Move.after("f3", "f1"));
        manager.commitChanges(addColumn);

        innerType =
                RowType.of(
                        new DataField(4, "f1", DataTypes.INT()),
                        new DataField(6, "f3", DataTypes.STRING(), ""),
                        new DataField(5, "f2", DataTypes.BIGINT()));
        middleType =
                RowType.of(
                        new DataField(2, "f1", DataTypes.STRING()),
                        new DataField(3, "f2", innerType));
        outerType =
                RowType.of(
                        new DataField(0, "k", DataTypes.INT()), new DataField(1, "v", middleType));
        assertThat(manager.latest().get().logicalRowType()).isEqualTo(outerType);

        assertThatCode(() -> manager.commitChanges(addColumn))
                .hasMessageContaining("Column v.f2.f3 already exists");
        SchemaChange middleColumnNotExistAddColumn =
                SchemaChange.addColumn(
                        new String[] {"v", "invalid", "f4"}, DataTypes.STRING(), "", null);
        assertThatCode(() -> manager.commitChanges(middleColumnNotExistAddColumn))
                .hasMessageContaining("Column v.invalid does not exist");

        // Add column f4 last
        SchemaChange addColumnLast =
                SchemaChange.addColumn(
                        new String[] {"v", "f2", "f4"},
                        DataTypes.DOUBLE(),
                        "test column",
                        SchemaChange.Move.last("f4"));
        manager.commitChanges(addColumnLast);

        // Verify the structure after adding f4
        innerType =
                RowType.of(
                        new DataField(4, "f1", DataTypes.INT()),
                        new DataField(6, "f3", DataTypes.STRING(), ""),
                        new DataField(5, "f2", DataTypes.BIGINT()),
                        new DataField(7, "f4", DataTypes.DOUBLE(), "test column"));
        middleType =
                RowType.of(
                        new DataField(2, "f1", DataTypes.STRING()),
                        new DataField(3, "f2", innerType));
        outerType =
                RowType.of(
                        new DataField(0, "k", DataTypes.INT()), new DataField(1, "v", middleType));
        assertThat(manager.latest().get().logicalRowType()).isEqualTo(outerType);

        // Add column f5 before f4
        SchemaChange addColumnBefore =
                SchemaChange.addColumn(
                        new String[] {"v", "f2", "f5"},
                        DataTypes.DOUBLE(),
                        "test column",
                        SchemaChange.Move.before("f5", "f4"));
        manager.commitChanges(addColumnBefore);
        // Verify the structure after adding f5
        innerType =
                RowType.of(
                        new DataField(4, "f1", DataTypes.INT()),
                        new DataField(6, "f3", DataTypes.STRING(), ""),
                        new DataField(5, "f2", DataTypes.BIGINT()),
                        new DataField(8, "f5", DataTypes.DOUBLE(), "test column"),
                        new DataField(7, "f4", DataTypes.DOUBLE(), "test column"));
        middleType =
                RowType.of(
                        new DataField(2, "f1", DataTypes.STRING()),
                        new DataField(3, "f2", innerType));
        outerType =
                RowType.of(
                        new DataField(0, "k", DataTypes.INT()), new DataField(1, "v", middleType));
        assertThat(manager.latest().get().logicalRowType()).isEqualTo(outerType);

        SchemaChange dropColumn = SchemaChange.dropColumn(new String[] {"v", "f2", "f1"});
        manager.commitChanges(dropColumn);

        // After dropping f1, the order should be: [f3, f2, f4]
        innerType =
                RowType.of(
                        new DataField(6, "f3", DataTypes.STRING(), ""),
                        new DataField(5, "f2", DataTypes.BIGINT()),
                        new DataField(8, "f5", DataTypes.DOUBLE(), "test column"),
                        new DataField(7, "f4", DataTypes.DOUBLE(), "test column"));
        middleType =
                RowType.of(
                        new DataField(2, "f1", DataTypes.STRING()),
                        new DataField(3, "f2", innerType));
        outerType =
                RowType.of(
                        new DataField(0, "k", DataTypes.INT()), new DataField(1, "v", middleType));
        assertThat(manager.latest().get().logicalRowType()).isEqualTo(outerType);

        assertThatCode(() -> manager.commitChanges(dropColumn))
                .hasMessageContaining("Column v.f2.f1 does not exist");
        SchemaChange middleColumnNotExistDropColumn =
                SchemaChange.dropColumn(new String[] {"v", "invalid", "f2"});
        assertThatCode(() -> manager.commitChanges(middleColumnNotExistDropColumn))
                .hasMessageContaining("Column v.invalid does not exist");

        // Test invalid move operations for nested columns
        SchemaChange invalidMoveColumn =
                SchemaChange.addColumn(
                        new String[] {"v", "f2", "f6"},
                        DataTypes.STRING(),
                        "",
                        SchemaChange.Move.after("f6", "nonexistent"));
        assertThatCode(() -> manager.commitChanges(invalidMoveColumn))
                .hasMessageContaining("Column nonexistent does not exist");
    }

    @ParameterizedTest
    @ValueSource(strings = {"true", "false"})
    public void testRenameColumnKeepsMapKeyTimeOptions(String overwriteOnEqualTs) throws Exception {
        RowType valueType =
                DataTypes.ROW(
                        DataTypes.FIELD(0, "events", DataTypes.INT()),
                        DataTypes.FIELD(1, "value", DataTypes.INT()));
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("events", DataTypes.MAP(DataTypes.INT(), valueType))
                        .primaryKey("id")
                        .option("merge-engine", "aggregation")
                        .option("fields.events.aggregate-function", "merge_map_with_keytime")
                        .option("fields.events.ts-field", "events")
                        .option("fields.events.overwrite-on-equal-ts", overwriteOnEqualTs)
                        .build();
        SchemaManager manager =
                new FileSystemSchemaManager(LocalFileIO.create(), new Path(tempDir.toString()));
        manager.createTable(schema);

        TableSchema renamed = manager.commitChanges(SchemaChange.renameColumn("events", "history"));

        assertThat(renamed.options())
                .containsEntry("fields.history.aggregate-function", "merge_map_with_keytime")
                .containsEntry("fields.history.ts-field", "events")
                .containsEntry("fields.history.overwrite-on-equal-ts", overwriteOnEqualTs)
                .doesNotContainKeys(
                        "fields.events.aggregate-function",
                        "fields.events.ts-field",
                        "fields.events.overwrite-on-equal-ts");
    }

    @Test
    public void testRenameNestedColumns() throws Exception {
        RowType innerType =
                RowType.of(
                        new DataField(4, "f1", DataTypes.INT()),
                        new DataField(5, "f2", DataTypes.BIGINT()));
        RowType middleType =
                RowType.of(
                        new DataField(2, "f1", DataTypes.STRING()),
                        new DataField(3, "f2", innerType));
        RowType outerType =
                RowType.of(
                        new DataField(0, "k", DataTypes.INT()), new DataField(1, "v", middleType));

        Schema schema =
                new Schema(
                        outerType.getFields(),
                        Collections.singletonList("k"),
                        Collections.emptyList(),
                        new HashMap<>(),
                        "");
        SchemaManager manager = new FileSystemSchemaManager(LocalFileIO.create(), path);
        manager.createTable(schema);

        SchemaChange renameColumn =
                SchemaChange.renameColumn(new String[] {"v", "f2", "f1"}, "f100");
        manager.commitChanges(renameColumn);

        innerType =
                RowType.of(
                        new DataField(4, "f100", DataTypes.INT()),
                        new DataField(5, "f2", DataTypes.BIGINT()));
        middleType =
                RowType.of(
                        new DataField(2, "f1", DataTypes.STRING()),
                        new DataField(3, "f2", innerType));
        outerType =
                RowType.of(
                        new DataField(0, "k", DataTypes.INT()), new DataField(1, "v", middleType));
        assertThat(manager.latest().get().logicalRowType()).isEqualTo(outerType);

        SchemaChange middleColumnNotExistRenameColumn =
                SchemaChange.renameColumn(new String[] {"v", "invalid", "f2"}, "f200");
        assertThatCode(() -> manager.commitChanges(middleColumnNotExistRenameColumn))
                .hasMessageContaining("Column v.invalid does not exist");

        SchemaChange lastColumnNotExistRenameColumn =
                SchemaChange.renameColumn(new String[] {"v", "f2", "invalid"}, "new_invalid");
        assertThatCode(() -> manager.commitChanges(lastColumnNotExistRenameColumn))
                .hasMessageContaining("Column v.f2.invalid does not exist");

        SchemaChange newNameAlreadyExistRenameColumn =
                SchemaChange.renameColumn(new String[] {"v", "f2", "f2"}, "f100");
        assertThatCode(() -> manager.commitChanges(newNameAlreadyExistRenameColumn))
                .hasMessageContaining("Column v.f2.f100 already exists");
    }

    @Test
    public void testUpdateNestedColumnType() throws Exception {
        RowType innerType =
                RowType.of(
                        new DataField(4, "f1", DataTypes.INT()),
                        new DataField(5, "f2", DataTypes.BIGINT()));
        RowType middleType =
                RowType.of(
                        new DataField(2, "f1", DataTypes.STRING()),
                        new DataField(3, "f2", innerType));
        RowType outerType =
                RowType.of(
                        new DataField(0, "k", DataTypes.INT()), new DataField(1, "v", middleType));

        Schema schema =
                new Schema(
                        outerType.getFields(),
                        Collections.singletonList("k"),
                        Collections.emptyList(),
                        new HashMap<>(),
                        "");
        SchemaManager manager = new FileSystemSchemaManager(LocalFileIO.create(), path);
        manager.createTable(schema);

        SchemaChange updateColumnType =
                SchemaChange.updateColumnType(
                        new String[] {"v", "f2", "f1"}, DataTypes.BIGINT(), false);
        manager.commitChanges(updateColumnType);

        innerType =
                RowType.of(
                        new DataField(4, "f1", DataTypes.BIGINT()),
                        new DataField(5, "f2", DataTypes.BIGINT()));
        middleType =
                RowType.of(
                        new DataField(2, "f1", DataTypes.STRING()),
                        new DataField(3, "f2", innerType));
        outerType =
                RowType.of(
                        new DataField(0, "k", DataTypes.INT()), new DataField(1, "v", middleType));
        assertThat(manager.latest().get().logicalRowType()).isEqualTo(outerType);

        SchemaChange middleColumnNotExistUpdateColumnType =
                SchemaChange.updateColumnType(
                        new String[] {"v", "invalid", "f1"}, DataTypes.BIGINT(), false);
        assertThatCode(() -> manager.commitChanges(middleColumnNotExistUpdateColumnType))
                .hasMessageContaining("Column v.invalid does not exist");
    }

    @Test
    public void testUpdateRowTypeInArrayAndMap() throws Exception {
        RowType innerType =
                RowType.of(
                        new DataField(2, "f1", DataTypes.INT()),
                        new DataField(3, "f2", DataTypes.BIGINT()));
        RowType outerType =
                RowType.of(
                        new DataField(0, "k", DataTypes.INT()),
                        new DataField(
                                1, "v", new ArrayType(new MapType(DataTypes.INT(), innerType))));

        Schema schema =
                new Schema(
                        outerType.getFields(),
                        Collections.singletonList("k"),
                        Collections.emptyList(),
                        new HashMap<>(),
                        "");
        SchemaManager manager = new FileSystemSchemaManager(LocalFileIO.create(), path);
        manager.createTable(schema);

        SchemaChange addColumn =
                SchemaChange.addColumn(
                        new String[] {"v", "element", "value", "f3"},
                        DataTypes.STRING(),
                        null,
                        SchemaChange.Move.first("f3"));
        SchemaChange dropColumn =
                SchemaChange.dropColumn(new String[] {"v", "element", "value", "f2"});
        SchemaChange updateColumnType =
                SchemaChange.updateColumnType(
                        new String[] {"v", "element", "value", "f1"}, DataTypes.BIGINT(), false);
        manager.commitChanges(addColumn, dropColumn, updateColumnType);

        innerType =
                RowType.of(
                        new DataField(4, "f3", DataTypes.STRING()),
                        new DataField(2, "f1", DataTypes.BIGINT()));
        outerType =
                RowType.of(
                        new DataField(0, "k", DataTypes.INT()),
                        new DataField(
                                1, "v", new ArrayType(new MapType(DataTypes.INT(), innerType))));
        assertThat(manager.latest().get().logicalRowType()).isEqualTo(outerType);
    }

    @Test
    public void testAlterDeletionVectorsMode() throws Exception {
        // create table
        Schema schema =
                new Schema(
                        rowType.getFields(),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        options,
                        "");
        Path tableRoot = new Path(tempDir.toString(), "table");
        SchemaManager manager = new FileSystemSchemaManager(LocalFileIO.create(), tableRoot);
        manager.createTable(schema);

        // write table
        FileStoreTable table = FileStoreTableFactory.create(LocalFileIO.create(), tableRoot);
        String commitUser = UUID.randomUUID().toString();
        TableWriteImpl<?> write =
                table.newWrite(commitUser).withIOManager(IOManager.create(tempDir + "/io"));
        TableCommitImpl commit = table.newCommit(commitUser);
        write.write(GenericRow.of(1, 10L, BinaryString.fromString("apple")));
        commit.commit(1, write.prepareCommit(false, 1));
        write.close();
        commit.close();

        // assert exception in alter table
        assertThatThrownBy(
                        () ->
                                manager.commitChanges(
                                        SchemaChange.setOption(
                                                DELETION_VECTORS_ENABLED.key(), "true")))
                .hasMessageContaining(
                        "If modifying table deletion-vectors mode without full-compaction, this may result in data duplication.");

        // assert not exception when set option
        manager.commitChanges(SchemaChange.setOption(DELETION_VECTORS_MODIFIABLE.key(), "true"));
        manager.commitChanges(SchemaChange.setOption(DELETION_VECTORS_ENABLED.key(), "true"));
        table = FileStoreTableFactory.create(LocalFileIO.create(), tableRoot);
        assertThat(table.options().get(DELETION_VECTORS_ENABLED.key())).isEqualTo("true");
    }

    @Test
    public void testRollbackSchemaSuccess() throws Exception {
        SchemaManager manager = new FileSystemSchemaManager(LocalFileIO.create(), path);
        manager.createTable(schema);
        long firstSchemaId = manager.latest().get().id();

        manager.commitChanges(SchemaChange.setOption("aa", "bb"));
        long secondSchemaId = manager.latest().get().id();
        assertThat(secondSchemaId).isEqualTo(firstSchemaId + 1);

        manager.commitChanges(SchemaChange.setOption("cc", "dd"));
        long thirdSchemaId = manager.latest().get().id();
        assertThat(thirdSchemaId).isEqualTo(firstSchemaId + 2);

        // rollback to first schema
        SnapshotManager snapshotManager =
                new SnapshotManager(LocalFileIO.create(), path, null, null, null);
        TagManager tagManager = new TagManager(LocalFileIO.create(), path);
        ChangelogManager changelogManager = new ChangelogManager(LocalFileIO.create(), path, null);
        manager.rollbackTo(firstSchemaId, snapshotManager, tagManager, changelogManager);

        assertThat(manager.latest().get().id()).isEqualTo(firstSchemaId);
        assertThat(manager.schemaExists(secondSchemaId)).isFalse();
        assertThat(manager.schemaExists(thirdSchemaId)).isFalse();
    }

    @Test
    public void testRollbackSchemaFailedDueToSnapshotReference() throws Exception {
        Schema appendOnlySchema =
                new Schema(
                        rowType.getFields(),
                        Collections.emptyList(),
                        Collections.emptyList(),
                        options,
                        "");
        Path tableRoot = new Path(tempDir.toString(), "table");
        SchemaManager manager = new FileSystemSchemaManager(LocalFileIO.create(), tableRoot);
        manager.createTable(appendOnlySchema);
        long firstSchemaId = manager.latest().get().id();

        // write data to create a snapshot referencing firstSchemaId
        FileStoreTable table = FileStoreTableFactory.create(LocalFileIO.create(), tableRoot);
        String commitUser = UUID.randomUUID().toString();
        TableWriteImpl<?> write =
                table.newWrite(commitUser).withIOManager(IOManager.create(tempDir + "/io"));
        TableCommitImpl commit = table.newCommit(commitUser);
        write.write(GenericRow.of(1, 10L, BinaryString.fromString("apple")));
        commit.commit(1, write.prepareCommit(false, 1));
        write.close();
        commit.close();

        // evolve schema
        manager.commitChanges(SchemaChange.setOption("aa", "bb"));
        long secondSchemaId = manager.latest().get().id();

        // write data to create a snapshot referencing secondSchemaId
        table = FileStoreTableFactory.create(LocalFileIO.create(), tableRoot);
        write = table.newWrite(commitUser).withIOManager(IOManager.create(tempDir + "/io"));
        commit = table.newCommit(commitUser);
        write.write(GenericRow.of(2, 20L, BinaryString.fromString("banana")));
        commit.commit(2, write.prepareCommit(false, 2));
        write.close();
        commit.close();

        // rollback to first schema should fail because snapshot references secondSchemaId
        SnapshotManager snapshotManager =
                new SnapshotManager(LocalFileIO.create(), tableRoot, null, null, null);
        TagManager tagManager = new TagManager(LocalFileIO.create(), tableRoot);
        ChangelogManager changelogManager =
                new ChangelogManager(LocalFileIO.create(), tableRoot, null);
        assertThatThrownBy(
                        () ->
                                manager.rollbackTo(
                                        firstSchemaId,
                                        snapshotManager,
                                        tagManager,
                                        changelogManager))
                .hasMessageContaining("Cannot rollback to schema " + firstSchemaId)
                .hasMessageContaining(
                        "schema "
                                + secondSchemaId
                                + " is still referenced by snapshots/tags/changelogs");
    }

    @Test
    public void testRollbackSchemaNotExist() throws Exception {
        SchemaManager manager = new FileSystemSchemaManager(LocalFileIO.create(), path);
        manager.createTable(schema);

        assertThatThrownBy(
                        () ->
                                manager.rollbackTo(
                                        999,
                                        new SnapshotManager(
                                                LocalFileIO.create(), path, null, null, null),
                                        new TagManager(LocalFileIO.create(), path),
                                        new ChangelogManager(LocalFileIO.create(), path, null)))
                .hasMessageContaining("Schema 999 does not exist");
    }

    private Schema schemaWithDefault(String defaultValue) {
        return new Schema(
                Arrays.asList(
                        new DataField(0, "id", DataTypes.INT()),
                        new DataField(1, "c", DataTypes.STRING(), null, defaultValue)),
                Collections.emptyList(),
                Collections.emptyList(),
                Collections.singletonMap(CoreOptions.BUCKET.key(), "-1"),
                "");
    }

    @Test
    public void testUpdateColumnTypeRejectsADefaultValueTheNewTypeCannotRead() throws Exception {
        retryArtificialException(() -> manager.createTable(schemaWithDefault("'abc'")));

        assertThatThrownBy(
                        () ->
                                retryArtificialException(
                                        () ->
                                                manager.commitChanges(
                                                        SchemaChange.updateColumnType(
                                                                "c", DataTypes.INT()))))
                .rootCause()
                .isInstanceOf(NumberFormatException.class);

        // the column is untouched, so the table is still writable
        TableSchema after = retryArtificialException(() -> manager.latest()).get();
        assertThat(after.fields().get(1).type()).isEqualTo(DataTypes.STRING());
        assertThatCode(
                        () ->
                                FileStoreTableFactory.create(LocalFileIO.create(), path, after)
                                        .newWrite("u"))
                .doesNotThrowAnyException();
    }

    @Test
    public void testUpdateColumnTypeKeepsADefaultValueTheNewTypeCanRead() throws Exception {
        retryArtificialException(() -> manager.createTable(schemaWithDefault("'123'")));

        retryArtificialException(
                () -> manager.commitChanges(SchemaChange.updateColumnType("c", DataTypes.INT())));

        TableSchema after = retryArtificialException(() -> manager.latest()).get();
        assertThat(after.fields().get(1).type()).isEqualTo(DataTypes.INT());
        assertThat(after.fields().get(1).defaultValue()).isEqualTo("'123'");
        assertThatCode(
                        () ->
                                FileStoreTableFactory.create(LocalFileIO.create(), path, after)
                                        .newWrite("u"))
                .doesNotThrowAnyException();
    }

    @Test
    public void testResetCannotWeakenAnOptionThatSetCannotWeaken() {
        // Resetting an option puts it back to its default. For these options the default is the
        // weaker value, so a reset is the same change that setting it explicitly already rejects.
        for (ConfigOption<Boolean> option :
                Arrays.asList(
                        DELETION_VECTORS_ENABLED,
                        IGNORE_DELETE,
                        IGNORE_UPDATE_BEFORE,
                        PARTIAL_UPDATE_REMOVE_RECORD_ON_DELETE)) {
            Map<String, String> enabled = new HashMap<>();
            enabled.put(option.key(), "true");
            assertThatThrownBy(
                            () -> SchemaManager.checkResetTableOption(enabled, option.key()),
                            option.key())
                    .isInstanceOf(UnsupportedOperationException.class);

            // resetting an option that is already at its default changes nothing
            Map<String, String> disabled = new HashMap<>();
            disabled.put(option.key(), "false");
            assertThatCode(() -> SchemaManager.checkResetTableOption(disabled, option.key()))
                    .as("%s", option.key())
                    .doesNotThrowAnyException();
        }
    }

    @Test
    public void testRemoveRecordOnDeleteCanOnlyBeEnabled() {
        String key = PARTIAL_UPDATE_REMOVE_RECORD_ON_DELETE.key();
        Map<String, String> options = new HashMap<>();
        options.put(CoreOptions.MERGE_ENGINE.key(), "partial-update");

        assertThatCode(() -> SchemaManager.checkAlterTableOption(options, key, null, "true"))
                .doesNotThrowAnyException();
        assertThatCode(() -> SchemaManager.checkAlterTableOption(options, key, "false", "TRUE"))
                .doesNotThrowAnyException();
        assertThatCode(() -> SchemaManager.checkAlterTableOption(options, key, null, "false"))
                .doesNotThrowAnyException();
        assertThatThrownBy(() -> SchemaManager.checkAlterTableOption(options, key, "true", "false"))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessage("Cannot change %s from true to false.", key);
    }
}
