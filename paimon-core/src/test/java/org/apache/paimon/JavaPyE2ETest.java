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

package org.apache.paimon;

import org.apache.paimon.append.dataevolution.DataEvolutionCompactCoordinator;
import org.apache.paimon.append.dataevolution.DataEvolutionCompactTask;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.BinaryVector;
import org.apache.paimon.data.Blob;
import org.apache.paimon.data.BlobData;
import org.apache.paimon.data.DataFormatTestUtil;
import org.apache.paimon.data.Decimal;
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericMap;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalArray;
import org.apache.paimon.data.InternalMap;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.data.serializer.InternalRowSerializer;
import org.apache.paimon.data.variant.GenericVariant;
import org.apache.paimon.data.variant.GenericVariantBuilder;
import org.apache.paimon.data.variant.GenericVariantUtil.Type;
import org.apache.paimon.deletionvectors.Bitmap64DeletionVector;
import org.apache.paimon.deletionvectors.BitmapDeletionVector;
import org.apache.paimon.deletionvectors.DeletionVector;
import org.apache.paimon.deletionvectors.append.BaseAppendDeleteFileMaintainer;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.fs.FileIOFinder;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.globalindex.ScanResult;
import org.apache.paimon.globalindex.sorted.SortedGlobalIndexScanner;
import org.apache.paimon.globalindex.sorted.SortedGlobalIndexTestUtils;
import org.apache.paimon.index.HashBucketAssigner;
import org.apache.paimon.index.IndexFileHandler;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.io.CompactIncrement;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.io.DataIncrement;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.manifest.IndexManifestEntry;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.options.MemorySize;
import org.apache.paimon.options.Options;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.schema.FileSystemSchemaManager;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.SchemaUtils;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.AppendOnlyFileStoreTable;
import org.apache.paimon.table.CatalogEnvironment;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.PrimaryKeyFileStoreTable;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.sink.InnerTableCommit;
import org.apache.paimon.table.sink.StreamTableCommit;
import org.apache.paimon.table.sink.StreamTableWrite;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.EndOfScanException;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.table.source.TableRead;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowKind;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.RangeHelper;
import org.apache.paimon.utils.TraceableFileIO;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.apache.paimon.CoreOptions.BUCKET;
import static org.apache.paimon.CoreOptions.DATA_EVOLUTION_ENABLED;
import static org.apache.paimon.CoreOptions.DELETION_VECTORS_ENABLED;
import static org.apache.paimon.CoreOptions.DELETION_VECTOR_BITMAP64;
import static org.apache.paimon.CoreOptions.GLOBAL_INDEX_ENABLED;
import static org.apache.paimon.CoreOptions.PATH;
import static org.apache.paimon.CoreOptions.ROW_TRACKING_ENABLED;
import static org.apache.paimon.CoreOptions.TARGET_FILE_SIZE;
import static org.apache.paimon.data.DataFormatTestUtil.internalRowToString;
import static org.apache.paimon.deletionvectors.DeletionVectorsIndexFile.DELETION_VECTORS_INDEX;
import static org.apache.paimon.globalindex.bitmap.BitmapGlobalIndexOptions.BITMAP_INDEX_COMPRESSION;
import static org.apache.paimon.globalindex.btree.BTreeIndexOptions.BTREE_INDEX_COMPRESSION;
import static org.apache.paimon.table.BucketMode.UNAWARE_BUCKET;
import static org.apache.paimon.table.SimpleTableTestBase.getResult;
import static org.apache.paimon.utils.DataEvolutionUtils.retrieveAnchorFile;
import static org.assertj.core.api.Assertions.assertThat;

/** Mixed language overwrite test for Java and Python interoperability. */
public class JavaPyE2ETest {

    private static final Logger LOG = LoggerFactory.getLogger(JavaPyE2ETest.class);

    java.nio.file.Path tempDir = Paths.get("../paimon-python/pypaimon/tests/e2e").toAbsolutePath();
    @TempDir java.nio.file.Path ioTempDir;

    // Fields from TableTestBase that we need
    protected final String commitUser = UUID.randomUUID().toString();
    protected Path warehouse;
    protected Catalog catalog;
    protected String database;

    @BeforeEach
    public void before() throws Exception {
        database = "default";

        // Create warehouse directory if it doesn't exist
        if (!Files.exists(tempDir.resolve("warehouse"))) {
            Files.createDirectories(tempDir.resolve("warehouse"));
        }

        warehouse = new Path(TraceableFileIO.SCHEME + "://" + tempDir.resolve("warehouse"));
        catalog = CatalogFactory.createCatalog(CatalogContext.create(warehouse));

        // Create database if it doesn't exist
        try {
            catalog.createDatabase(database, false);
        } catch (Catalog.DatabaseAlreadyExistException e) {
            // Database already exists, ignore
        }
    }

    @Test
    @EnabledIfSystemProperty(named = "run.e2e.tests", matches = "true")
    public void testReadAppendTable() throws Exception {
        for (String format : Arrays.asList("parquet", "orc", "avro")) {
            Identifier identifier = identifier("mixed_test_append_tablep_" + format);
            Table table = catalog.getTable(identifier);
            FileStoreTable fileStoreTable = (FileStoreTable) table;
            List<Split> splits =
                    new ArrayList<>(fileStoreTable.newSnapshotReader().read().dataSplits());
            List<String> res =
                    getResult(
                            fileStoreTable.newRead(),
                            splits,
                            row -> DataFormatTestUtil.toStringNoRowKind(row, table.rowType()));
            assertThat(res).hasSize(6);
            for (String prefix :
                    Arrays.asList(
                            "1, Apple, Fruit, 1.5, ",
                            "2, Banana, Fruit, 0.8, ",
                            "3, Carrot, Vegetable, 0.6, ",
                            "4, Broccoli, Vegetable, 1.2, ",
                            "5, Chicken, Meat, 5.0, ",
                            "6, Beef, Meat, 8.0, ")) {
                assertThat(res).anySatisfy(row -> assertThat(row).startsWith(prefix));
            }
            LOG.info("Read append table: {} row(s)", res.size());
        }
    }

    @Test
    @EnabledIfSystemProperty(named = "run.e2e.tests", matches = "true")
    public void testJavaWriteReadAppendTable() throws Exception {
        for (String format : Arrays.asList("parquet", "orc", "avro")) {
            Identifier identifier = identifier("mixed_test_append_tablej_" + format);
            Schema schema =
                    Schema.newBuilder()
                            .column("id", DataTypes.INT())
                            .column("name", DataTypes.STRING())
                            .column("category", DataTypes.STRING())
                            .column("value", DataTypes.DOUBLE())
                            .partitionKeys("category")
                            .option("file.format", format)
                            .build();
            catalog.dropTable(identifier, true);
            catalog.createTable(identifier, schema, false);
            FileStoreTable table = (FileStoreTable) catalog.getTable(identifier);
            String[] names = {"Apple", "Banana", "Carrot", "Broccoli", "Chicken", "Beef"};
            String[] categories = {"Fruit", "Fruit", "Vegetable", "Vegetable", "Meat", "Meat"};
            double[] values = {1.5, 0.8, 0.6, 1.2, 5.0, 8.0};
            try (StreamTableWrite write = table.newWrite(commitUser);
                    InnerTableCommit commit = table.newCommit(commitUser)) {
                for (int i = 0; i < names.length; i++) {
                    write.write(
                            GenericRow.of(
                                    i + 1,
                                    BinaryString.fromString(names[i]),
                                    BinaryString.fromString(categories[i]),
                                    values[i]));
                }
                commit.commit(0, write.prepareCommit(true, 0));
            }
            List<Split> splits = new ArrayList<>(table.newSnapshotReader().read().dataSplits());
            assertThat(
                            getResult(
                                    table.newRead(),
                                    splits,
                                    row ->
                                            DataFormatTestUtil.toStringNoRowKind(
                                                    row, table.rowType())))
                    .containsExactlyInAnyOrder(
                            "1, Apple, Fruit, 1.5",
                            "2, Banana, Fruit, 0.8",
                            "3, Carrot, Vegetable, 0.6",
                            "4, Broccoli, Vegetable, 1.2",
                            "5, Chicken, Meat, 5.0",
                            "6, Beef, Meat, 8.0");
        }
    }

    @Test
    @EnabledIfSystemProperty(named = "run.e2e.tests", matches = "true")
    public void testJavaWriteReadPkTable() throws Exception {
        for (String format : Arrays.asList("parquet", "orc", "avro")) {
            Identifier identifier = identifier("mixed_test_pk_tablej_" + format);
            Schema schema =
                    Schema.newBuilder()
                            .column("id", DataTypes.INT())
                            .column("name", DataTypes.STRING())
                            .column("category", DataTypes.STRING())
                            .column("value", DataTypes.DOUBLE())
                            .column("ts", DataTypes.TIMESTAMP())
                            .column("ts_ltz", DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE())
                            .column("t", DataTypes.TIME())
                            .column("bin_data", DataTypes.BINARY(20))
                            .column(
                                    "metadata",
                                    DataTypes.ROW(
                                            DataTypes.FIELD(0, "source", DataTypes.STRING()),
                                            DataTypes.FIELD(1, "created_at", DataTypes.BIGINT()),
                                            DataTypes.FIELD(
                                                    2,
                                                    "location",
                                                    DataTypes.ROW(
                                                            DataTypes.FIELD(
                                                                    0, "city", DataTypes.STRING()),
                                                            DataTypes.FIELD(
                                                                    1,
                                                                    "country",
                                                                    DataTypes.STRING())))))
                            .primaryKey("id")
                            .partitionKeys("category")
                            .option("dynamic-partition-overwrite", "false")
                            .option("bucket", "2")
                            .option("file.format", format)
                            .build();

            catalog.createTable(identifier, schema, true);
            Table table = catalog.getTable(identifier);
            FileStoreTable fileStoreTable = (FileStoreTable) table;

            try (StreamTableWrite write = fileStoreTable.newWrite(commitUser);
                    InnerTableCommit commit = fileStoreTable.newCommit(commitUser)) {

                write.write(
                        createRow7Cols(
                                1,
                                "Apple",
                                "Fruit",
                                1.5,
                                1000000L,
                                2000000L,
                                1000,
                                "apple_bin_data".getBytes(),
                                "store1",
                                1001L,
                                "Beijing",
                                "China"));
                write.write(
                        createRow7Cols(
                                2,
                                "Banana",
                                "Fruit",
                                0.8,
                                1000001L,
                                2000001L,
                                2000,
                                "banana_bin".getBytes(),
                                "store1",
                                1002L,
                                "Shanghai",
                                "China"));
                write.write(
                        createRow7Cols(
                                3,
                                "Carrot",
                                "Vegetable",
                                0.6,
                                1000002L,
                                2000002L,
                                3000,
                                "carrot".getBytes(),
                                "store2",
                                1003L,
                                "Tokyo",
                                "Japan"));
                write.write(
                        createRow7Cols(
                                4,
                                "Broccoli",
                                "Vegetable",
                                1.2,
                                1000003L,
                                2000003L,
                                4000,
                                "broccoli_binary_data".getBytes(),
                                "store2",
                                1004L,
                                "Seoul",
                                "Korea"));
                write.write(
                        createRow7Cols(
                                5,
                                "Chicken",
                                "Meat",
                                5.0,
                                1000004L,
                                2000004L,
                                5000,
                                "chicken".getBytes(),
                                "store3",
                                1005L,
                                "NewYork",
                                "USA"));
                write.write(
                        createRow7Cols(
                                6,
                                "Beef",
                                "Meat",
                                8.0,
                                1000005L,
                                2000005L,
                                6000,
                                "beef_data".getBytes(),
                                "store3",
                                1006L,
                                "London",
                                "UK"));
                // Row with null partition value -> __DEFAULT_PARTITION__
                write.write(
                        GenericRow.of(
                                7,
                                BinaryString.fromString("Tofu"),
                                null,
                                3.0,
                                org.apache.paimon.data.Timestamp.fromEpochMillis(1000006L),
                                org.apache.paimon.data.Timestamp.fromEpochMillis(2000006L),
                                7000,
                                "tofu".getBytes(),
                                GenericRow.of(
                                        BinaryString.fromString("store4"),
                                        1007L,
                                        GenericRow.of(
                                                BinaryString.fromString("Paris"),
                                                BinaryString.fromString("France")))));

                commit.commit(0, write.prepareCommit(true, 0));
            }

            List<Split> splits =
                    new ArrayList<>(fileStoreTable.newSnapshotReader().read().dataSplits());
            TableRead read = fileStoreTable.newRead();
            List<String> res =
                    getResult(read, splits, row -> rowToStringWithStruct(row, table.rowType()));
            assertThat(res)
                    .containsExactlyInAnyOrder(
                            "+I[1, Apple, Fruit, 1.5, 1970-01-01T00:16:40, 1970-01-01T00:33:20, 1000, [97, 112, 112, 108, 101, 95, 98, 105, 110, 95, 100, 97, 116, 97], (store1, 1001, (Beijing, China))]",
                            "+I[2, Banana, Fruit, 0.8, 1970-01-01T00:16:40.001, 1970-01-01T00:33:20.001, 2000, [98, 97, 110, 97, 110, 97, 95, 98, 105, 110], (store1, 1002, (Shanghai, China))]",
                            "+I[3, Carrot, Vegetable, 0.6, 1970-01-01T00:16:40.002, 1970-01-01T00:33:20.002, 3000, [99, 97, 114, 114, 111, 116], (store2, 1003, (Tokyo, Japan))]",
                            "+I[4, Broccoli, Vegetable, 1.2, 1970-01-01T00:16:40.003, 1970-01-01T00:33:20.003, 4000, [98, 114, 111, 99, 99, 111, 108, 105, 95, 98, 105, 110, 97, 114, 121, 95, 100, 97, 116, 97], (store2, 1004, (Seoul, Korea))]",
                            "+I[5, Chicken, Meat, 5.0, 1970-01-01T00:16:40.004, 1970-01-01T00:33:20.004, 5000, [99, 104, 105, 99, 107, 101, 110], (store3, 1005, (NewYork, USA))]",
                            "+I[6, Beef, Meat, 8.0, 1970-01-01T00:16:40.005, 1970-01-01T00:33:20.005, 6000, [98, 101, 101, 102, 95, 100, 97, 116, 97], (store3, 1006, (London, UK))]",
                            "+I[7, Tofu, NULL, 3.0, 1970-01-01T00:16:40.006, 1970-01-01T00:33:20.006, 7000, [116, 111, 102, 117], (store4, 1007, (Paris, France))]");
        }
    }

    @Test
    @EnabledIfSystemProperty(named = "run.e2e.tests", matches = "true")
    public void testJavaWriteDynamicBucketHashIndex() throws Exception {
        Identifier identifier = identifier("dynamic_hash_java_to_python");
        Schema schema =
                Schema.newBuilder()
                        .column("key1", DataTypes.STRING())
                        .column("key2", DataTypes.BIGINT())
                        .column("value", DataTypes.STRING())
                        .primaryKey("key1", "key2")
                        .option("bucket", "-1")
                        .option("dynamic-bucket.target-row-num", "1")
                        .option("file.format", "parquet")
                        .build();
        catalog.createTable(identifier, schema, true);
        FileStoreTable table = (FileStoreTable) catalog.getTable(identifier);

        try (StreamTableWrite write = table.newWrite(commitUser);
                InnerTableCommit commit = table.newCommit(commitUser)) {
            GenericRow row =
                    GenericRow.of(
                            BinaryString.fromString("hello-java"),
                            42L,
                            BinaryString.fromString("java-old"));
            write.write(row, assignDynamicBucket(table, row));
            commit.commit(0, write.prepareCommit(true, 0));
        }
    }

    @Test
    @EnabledIfSystemProperty(named = "run.e2e.tests", matches = "true")
    public void testPKDeletionVectorWrite() throws Exception {
        Consumer<Options> optionsSetter =
                options -> {
                    // let level has many files
                    options.set(TARGET_FILE_SIZE, new MemorySize(1));
                    options.set(DELETION_VECTORS_ENABLED, true);
                };
        String tableName = "test_pk_dv";
        Path tablePath = new Path(warehouse.toString() + "/default.db/" + tableName);
        FileStoreTable table = createFileStoreTable(optionsSetter, tablePath);
        try (IOManager ioManager = IOManager.create(ioTempDir.toString());
                StreamTableWrite write = table.newWrite(commitUser).withIOManager(ioManager);
                StreamTableCommit commit = table.newCommit(commitUser)) {

            write.write(createRow3Cols(1, 10, 100L));
            write.write(createRow3Cols(2, 20, 200L));
            write.write(createRow3Cols(1, 11, 101L));
            commit.commit(0, write.prepareCommit(true, 0));

            write.write(createRow3Cols(1, 10, 1000L));
            write.write(createRow3Cols(2, 21, 201L));
            write.write(createRow3Cols(2, 21, 2001L));
            commit.commit(1, write.prepareCommit(true, 1));

            write.write(createRow3Cols(1, 11, 1001L));
            write.write(createRow3Cols(2, 21, 20001L));
            write.write(createRow3Cols(2, 22, 202L));
            write.write(createRow3ColsWithKind(RowKind.DELETE, 1, 11, 1001L));
            commit.commit(2, write.prepareCommit(true, 2));
            write.write(createRow3ColsWithKind(RowKind.DELETE, 2, 20, 200L));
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
                    .containsExactlyInAnyOrder(
                            "+I[1, 10, 1000]", "+I[2, 21, 20001]", "+I[2, 22, 202]");
        }
        assertSpillDirectoryEmpty();
    }

    @Test
    @EnabledIfSystemProperty(named = "run.e2e.tests", matches = "true")
    public void testPKDeletionVectorWriteMultiBatch() throws Exception {
        Consumer<Options> optionsSetter =
                options -> {
                    // let level has many files
                    options.set(TARGET_FILE_SIZE, new MemorySize(128 * 1024));
                    options.set(DELETION_VECTORS_ENABLED, true);
                };
        String tableName = "test_pk_dv_multi_batch";
        Path tablePath = new Path(warehouse.toString() + "/default.db/" + tableName);
        FileStoreTable table = createFileStoreTable(optionsSetter, tablePath);
        try (IOManager ioManager = IOManager.create(ioTempDir.toString());
                StreamTableWrite write = table.newWrite(commitUser).withIOManager(ioManager);
                StreamTableCommit commit = table.newCommit(commitUser)) {

            // Write 10000 records
            for (int i = 1; i <= 10000; i++) {
                write.write(createRow3Cols(1, i * 10, (long) i * 100));
            }
            commit.commit(0, write.prepareCommit(false, 0));

            // Delete the 81930th record
            write.write(createRow3ColsWithKind(RowKind.DELETE, 1, 81930, 819300L));
            commit.commit(1, write.prepareCommit(true, 1));

            Function<InternalRow, String> rowDataToString =
                    row ->
                            internalRowToString(
                                    row,
                                    DataTypes.ROW(
                                            DataTypes.INT(), DataTypes.INT(), DataTypes.BIGINT()));
            List<String> result =
                    getResult(table.newRead(), table.newScan().plan().splits(), rowDataToString);

            // Verify the count is 9999
            assertThat(result).hasSize(9999);

            assertThat(result).doesNotContain("+I[1, 81930, 819300]");

            assertThat(result).contains("+I[1, 10, 100]");
            assertThat(result).contains("+I[1, 100000, 1000000]");
        }
        assertSpillDirectoryEmpty();
    }

    @Test
    @EnabledIfSystemProperty(named = "run.e2e.tests", matches = "true")
    public void testPKDeletionVectorWriteMultiBatchRawConvertable() throws Exception {
        Consumer<Options> optionsSetter =
                options -> {
                    options.set(DELETION_VECTORS_ENABLED, true);
                };
        String tableName = "test_pk_dv_raw_convertable";
        Path tablePath = new Path(warehouse.toString() + "/default.db/" + tableName);
        FileStoreTable table = createFileStoreTable(optionsSetter, tablePath);
        try (IOManager ioManager = IOManager.create(ioTempDir.toString());
                StreamTableWrite write = table.newWrite(commitUser).withIOManager(ioManager);
                StreamTableCommit commit = table.newCommit(commitUser)) {

            for (int i = 1; i <= 10000; i++) {
                write.write(createRow3Cols(1, i * 10, (long) i * 100));
            }
            commit.commit(0, write.prepareCommit(false, 0));

            write.write(createRow3ColsWithKind(RowKind.DELETE, 1, 81930, 819300L));
            commit.commit(1, write.prepareCommit(true, 1));

            Function<InternalRow, String> rowDataToString =
                    row ->
                            internalRowToString(
                                    row,
                                    DataTypes.ROW(
                                            DataTypes.INT(), DataTypes.INT(), DataTypes.BIGINT()));
            List<String> result =
                    getResult(table.newRead(), table.newScan().plan().splits(), rowDataToString);

            assertThat(result).hasSize(9999);

            assertThat(result).doesNotContain("+I[1, 81930, 819300]");

            // Verify some sample records exist
            assertThat(result).contains("+I[1, 10, 100]");
            assertThat(result).contains("+I[1, 100000, 1000000]");
        }
        assertSpillDirectoryEmpty();
    }

    @Test
    @EnabledIfSystemProperty(named = "run.e2e.tests", matches = "true")
    public void testReadPkTable() throws Exception {
        for (String format : Arrays.asList("parquet", "orc", "avro")) {
            Identifier identifier = identifier("mixed_test_pk_tablep_" + format);
            Table table = catalog.getTable(identifier);
            FileStoreTable fileStoreTable = (FileStoreTable) table;
            List<Split> splits =
                    new ArrayList<>(fileStoreTable.newSnapshotReader().read().dataSplits());
            TableRead read = fileStoreTable.newRead();
            List<String> res =
                    getResult(read, splits, row -> rowToStringWithStruct(row, table.rowType()));
            LOG.info("Result for {}: {} row(s)", format, res.size());
            assertThat(table.rowType().getFieldTypes().get(4)).isEqualTo(DataTypes.TIMESTAMP());
            assertThat(table.rowType().getFieldTypes().get(5))
                    .isEqualTo(DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE());
            assertThat(table.rowType().getFieldTypes().get(6)).isEqualTo(DataTypes.TIME());
            assertThat(table.rowType().getFieldTypes().get(7)).isInstanceOf(RowType.class);
            RowType metadataType = (RowType) table.rowType().getFieldTypes().get(7);
            assertThat(metadataType.getFieldTypes().get(2)).isInstanceOf(RowType.class);
            assertThat(res)
                    .containsExactlyInAnyOrder(
                            "+I[1, Apple, Fruit, 1.5, 1970-01-01T00:16:40, 1970-01-01T00:33:20, 1000, (store1, 1001, (Beijing, China))]",
                            "+I[2, Banana, Fruit, 0.8, 1970-01-01T00:16:40.001, 1970-01-01T00:33:20.001, 2000, (store1, 1002, (Shanghai, China))]",
                            "+I[3, Carrot, Vegetable, 0.6, 1970-01-01T00:16:40.002, 1970-01-01T00:33:20.002, 3000, (store2, 1003, (Tokyo, Japan))]",
                            "+I[4, Broccoli, Vegetable, 1.2, 1970-01-01T00:16:40.003, 1970-01-01T00:33:20.003, 4000, (store2, 1004, (Seoul, Korea))]",
                            "+I[5, Chicken, Meat, 5.0, 1970-01-01T00:16:40.004, 1970-01-01T00:33:20.004, 5000, (store3, 1005, (NewYork, USA))]",
                            "+I[6, Beef, Meat, 8.0, 1970-01-01T00:16:40.005, 1970-01-01T00:33:20.005, 6000, (store3, 1006, (London, UK))]");

            PredicateBuilder predicateBuilder = new PredicateBuilder(table.rowType());
            int[] ids = {1, 2, 3, 4, 5, 6};
            String[] names = {"Apple", "Banana", "Carrot", "Broccoli", "Chicken", "Beef"};
            for (int i = 0; i < ids.length; i++) {
                int id = ids[i];
                String expectedName = names[i];
                Predicate predicate = predicateBuilder.equal(0, id);
                ReadBuilder readBuilder = fileStoreTable.newReadBuilder().withFilter(predicate);
                List<String> byKey =
                        getResult(
                                readBuilder.newRead(),
                                readBuilder.newScan().plan().splits(),
                                row -> rowToStringWithStruct(row, table.rowType()));
                List<String> matching =
                        byKey.stream()
                                .filter(s -> s.trim().startsWith("+I[" + id + ", "))
                                .collect(Collectors.toList());
                assertThat(matching)
                        .as(
                                "Python wrote row id=%d; Java read with predicate id=%d should return it.",
                                id, id)
                        .hasSize(1);
                assertThat(matching.get(0)).contains(String.valueOf(id)).contains(expectedName);
            }
        }
    }

    @Test
    @EnabledIfSystemProperty(named = "run.e2e.tests", matches = "true")
    public void testReadPythonFloatingSequence() throws Exception {
        for (String type : Arrays.asList("float", "double")) {
            for (String order : Arrays.asList("ascending", "descending")) {
                for (String grouping : Arrays.asList("batch", "commits")) {
                    FileStoreTable table =
                            (FileStoreTable)
                                    catalog.getTable(
                                            identifier(
                                                    "floating_sequence_"
                                                            + type
                                                            + "_"
                                                            + order
                                                            + "_"
                                                            + grouping));
                    List<String> result =
                            getResult(
                                    table.newRead(),
                                    table.newScan().plan().splits(),
                                    row -> {
                                        String sequence =
                                                row.isNullAt(1)
                                                        ? "null"
                                                        : "float".equals(type)
                                                                ? Float.toString(row.getFloat(1))
                                                                : Double.toString(row.getDouble(1));
                                        return row.getInt(0)
                                                + ":"
                                                + row.getString(2)
                                                + ":"
                                                + sequence;
                                    });
                    List<String> expected =
                            new ArrayList<>(
                                    Arrays.asList(
                                            "5:nan:NaN",
                                            "6:nan:NaN",
                                            "8:nan-last:NaN",
                                            "10:null-last:null"));
                    if ("ascending".equals(order)) {
                        expected.addAll(
                                Arrays.asList(
                                        "1:nan:NaN",
                                        "2:nan:NaN",
                                        "3:positive-zero:0.0",
                                        "4:positive-zero:0.0",
                                        "7:nan:NaN",
                                        "9:finite:1.0"));
                    } else {
                        expected.addAll(
                                Arrays.asList(
                                        "1:finite:1.0",
                                        "2:finite:1.0",
                                        "3:negative-zero:-0.0",
                                        "4:negative-zero:-0.0",
                                        "7:infinity:Infinity",
                                        "9:negative-infinity:-Infinity"));
                    }
                    assertThat(result)
                            .as("%s sequence, %s, Python %s", type, order, grouping)
                            .containsExactlyInAnyOrderElementsOf(expected);
                }
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"bound", "other"})
    @EnabledIfSystemProperty(named = "run.e2e.tests", matches = "true")
    public void testReadPythonRenamedSequenceField(String scenario) throws Exception {
        Table table = catalog.getTable(identifier("renamed_sequence_field_" + scenario));
        ReadBuilder builder =
                table.newReadBuilder()
                        .withProjection(new int[] {table.rowType().getFieldIndex("amount")});
        assertThat(
                        getResult(
                                builder.newRead(),
                                builder.newScan().plan().splits(),
                                row -> String.valueOf(row.getInt(0))))
                .containsExactly("100");
    }

    @Test
    @EnabledIfSystemProperty(named = "run.e2e.tests", matches = "true")
    public void testReadPythonBucketedAppendOrder() throws Exception {
        FileStoreTable table =
                (FileStoreTable)
                        catalog.getTable(identifier("bucketed_append_order_python_to_java"));
        // The bucket already holds six files, so this write compacts it.
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = builder.newWrite();
                BatchTableCommit commit = builder.newCommit()) {
            write.write(GenericRow.of(1, 6));
            commit.commit(write.prepareCommit());
        }

        List<String> result =
                getResult(
                        table.newRead(),
                        table.newScan().plan().splits(),
                        row -> String.valueOf(row.getInt(1)));
        assertThat(result).containsExactly("0", "1", "2", "3", "4", "5", "6");
    }

    @Test
    @EnabledIfSystemProperty(named = "run.e2e.tests", matches = "true")
    public void testReadPythonDynamicBucketHashIndex() throws Exception {
        Identifier identifier = identifier("dynamic_hash_python_to_java");
        FileStoreTable table = (FileStoreTable) catalog.getTable(identifier);

        try (StreamTableWrite write = table.newWrite(commitUser);
                InnerTableCommit commit = table.newCommit(commitUser)) {
            GenericRow row =
                    GenericRow.of(
                            BinaryString.fromString("hello-java"),
                            42L,
                            BinaryString.fromString("java-new"));
            write.write(row, assignDynamicBucket(table, row));
            commit.commit(1, write.prepareCommit(true, 1));
        }

        List<String> result =
                getResult(
                        table.newRead(),
                        table.newScan().plan().splits(),
                        row -> DataFormatTestUtil.toStringNoRowKind(row, table.rowType()));
        assertThat(result)
                .containsExactlyInAnyOrder(
                        "hello-java, 42, java-new", "python-only, 7, python-only");
    }

    @Test
    @EnabledIfSystemProperty(named = "run.e2e.tests", matches = "true")
    public void testReadPythonColumnDefaultValues() throws Exception {
        FileStoreTable table =
                (FileStoreTable) catalog.getTable(identifier("column_defaults_python_to_java"));
        assertThat(table.rowType().getFields())
                .extracting(DataField::defaultValue)
                .containsExactly(
                        null,
                        "12:30+01",
                        "2024-02-31 24:00:00",
                        "+12345-01-01",
                        "2024-01-01T24:00",
                        "0e-2147483645",
                        "12345678901",
                        "1700000000000",
                        "''",
                        "١.٢");

        // Opening the writer casts every default; null fields take their default.
        BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = writeBuilder.newWrite();
                BatchTableCommit commit = writeBuilder.newCommit()) {
            write.write(GenericRow.of(1, null, null, null, null, null, null, null, null, null));
            commit.commit(write.prepareCommit());
        }

        List<String> result =
                getResult(
                        table.newRead(),
                        table.newScan().plan().splits(),
                        row ->
                                row.getInt(0)
                                        + ", "
                                        + row.getInt(1)
                                        + ", "
                                        + row.getTimestamp(2, 3)
                                        + ", "
                                        + row.getTimestamp(3, 3)
                                        + ", "
                                        + row.getTimestamp(4, 3)
                                        + ", "
                                        + row.getDecimal(5, 10, 2)
                                        + ", "
                                        + row.isNullAt(6)
                                        + ", "
                                        + row.getTimestamp(7, 3)
                                        + ", ["
                                        + row.getString(8)
                                        + "], "
                                        + row.getDecimal(9, 10, 2));
        Timestamp nextLocalMidnight =
                Timestamp.fromInstant(
                        LocalDateTime.of(2024, 1, 2, 0, 0)
                                .atZone(ZoneId.systemDefault())
                                .toInstant());
        // parseTime adds a '+hh' offset to the hour, so 12:30+01 is 13:30.
        assertThat(result)
                .containsExactly(
                        "1, "
                                + (13 * 3600 + 30 * 60) * 1000
                                + ", 2024-03-01T00:00, +12345-01-01T00:00, "
                                + nextLocalMidnight
                                + ", 0.00, true, 2023-11-14T22:13:20, [], 1.20");
    }

    private int assignDynamicBucket(FileStoreTable table, InternalRow row) {
        InternalRowSerializer serializer =
                new InternalRowSerializer(DataTypes.STRING(), DataTypes.BIGINT());
        int keyHash =
                serializer.toBinaryRow(GenericRow.of(row.getString(0), row.getLong(1))).hashCode();
        HashBucketAssigner assigner =
                new HashBucketAssigner(
                        table.snapshotManager(),
                        commitUser,
                        table.store().newIndexFileHandler(),
                        1,
                        1,
                        0,
                        1,
                        -1);
        return assigner.assign(BinaryRow.EMPTY_ROW, keyHash);
    }

    private void assertSpillDirectoryEmpty() throws Exception {
        try (Stream<java.nio.file.Path> files = Files.list(ioTempDir)) {
            assertThat(files).isEmpty();
        }
    }

    @Test
    @EnabledIfSystemProperty(named = "run.e2e.tests", matches = "true")
    public void testBtreeIndexWrite() throws Exception {
        testBtreeIndexWriteString();
        testBtreeIndexWriteInt();
        testBtreeIndexWriteBigInt();
        testBtreeIndexWriteLarge();
        testBtreeIndexWriteNull();
    }

    @Test
    @EnabledIfSystemProperty(named = "run.e2e.tests", matches = "true")
    public void testBtreeRawFallbackWrite() throws Exception {
        RowType rowType =
                RowType.of(
                        new DataType[] {DataTypes.STRING(), DataTypes.STRING()},
                        new String[] {"k", "v"});
        Options options = new Options();
        Path tablePath = new Path(warehouse.toString() + "/default.db/test_btree_raw_fallback");
        LocalFileIO.create().delete(tablePath, true);
        options.set(PATH, tablePath.toString());
        options.set(ROW_TRACKING_ENABLED, true);
        options.set(DATA_EVOLUTION_ENABLED, true);
        options.set(GLOBAL_INDEX_ENABLED, true);
        TableSchema tableSchema =
                SchemaUtils.forceCommit(
                        new FileSystemSchemaManager(LocalFileIO.create(), tablePath),
                        new Schema(
                                rowType.getFields(),
                                Collections.emptyList(),
                                Collections.emptyList(),
                                options.toMap(),
                                ""));
        AppendOnlyFileStoreTable table =
                new AppendOnlyFileStoreTable(
                        FileIOFinder.find(tablePath),
                        tablePath,
                        tableSchema,
                        CatalogEnvironment.empty());

        BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = writeBuilder.newWrite();
                BatchTableCommit commit = writeBuilder.newCommit()) {
            write.write(
                    GenericRow.of(BinaryString.fromString("k1"), BinaryString.fromString("v1")));
            write.write(
                    GenericRow.of(BinaryString.fromString("k2"), BinaryString.fromString("v2")));
            write.write(
                    GenericRow.of(BinaryString.fromString("k3"), BinaryString.fromString("v3")));
            commit.commit(write.prepareCommit());
        }

        try (BatchTableCommit commit = writeBuilder.newCommit()) {
            commit.commit(buildSortedIndex(table, "btree", "k"));
        }

        try (BatchTableWrite write = writeBuilder.newWrite();
                BatchTableCommit commit = writeBuilder.newCommit()) {
            write.write(
                    GenericRow.of(BinaryString.fromString("k4"), BinaryString.fromString("v4")));
            commit.commit(write.prepareCommit());
        }

        List<IndexManifestEntry> indexEntries =
                table.indexManifestFileReader().read(table.latestSnapshot().get().indexManifest);
        assertThat(indexEntries)
                .singleElement()
                .matches(entry -> entry.indexFile().rowCount() == 3);
    }

    @Test
    @EnabledIfSystemProperty(named = "run.e2e.tests", matches = "true")
    public void testBitmapIndexWrite() throws Exception {
        // create table
        RowType rowType =
                RowType.of(
                        new DataType[] {DataTypes.STRING(), DataTypes.STRING()},
                        new String[] {"k", "v"});
        Options options = new Options();
        Path tablePath = new Path(warehouse.toString() + "/default.db/test_bitmap_index_string");
        LocalFileIO.create().delete(tablePath, true);
        options.set(PATH, tablePath.toString());
        options.set(ROW_TRACKING_ENABLED, true);
        options.set(DATA_EVOLUTION_ENABLED, true);
        options.set(GLOBAL_INDEX_ENABLED, true);
        TableSchema tableSchema =
                SchemaUtils.forceCommit(
                        new FileSystemSchemaManager(LocalFileIO.create(), tablePath),
                        new Schema(
                                rowType.getFields(),
                                Collections.emptyList(),
                                Collections.emptyList(),
                                options.toMap(),
                                ""));
        AppendOnlyFileStoreTable table =
                new AppendOnlyFileStoreTable(
                        FileIOFinder.find(tablePath),
                        tablePath,
                        tableSchema,
                        CatalogEnvironment.empty());

        // write data
        BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = writeBuilder.newWrite();
                BatchTableCommit commit = writeBuilder.newCommit()) {
            write.write(
                    GenericRow.of(BinaryString.fromString("k1"), BinaryString.fromString("v1")));
            write.write(
                    GenericRow.of(BinaryString.fromString("k2"), BinaryString.fromString("v2")));
            write.write(
                    GenericRow.of(BinaryString.fromString("k2"), BinaryString.fromString("v2b")));
            write.write(
                    GenericRow.of(BinaryString.fromString("k3"), BinaryString.fromString("v3")));
            write.write(GenericRow.of(null, BinaryString.fromString("v_null")));
            commit.commit(write.prepareCommit());
        }

        // build index
        try (BatchTableCommit commit = writeBuilder.newCommit()) {
            commit.commit(buildSortedIndex(table, "bitmap", "k"));
        }

        // assert index
        List<IndexManifestEntry> indexEntries =
                table.indexManifestFileReader().read(table.latestSnapshot().get().indexManifest);
        assertThat(indexEntries)
                .singleElement()
                .matches(entry -> entry.indexFile().rowCount() == 5);

        // read index
        PredicateBuilder predicateBuilder = new PredicateBuilder(table.rowType());
        ReadBuilder readBuilder =
                table.newReadBuilder()
                        .withFilter(predicateBuilder.equal(0, BinaryString.fromString("k2")));
        List<String> result = new ArrayList<>();
        readBuilder
                .newRead()
                .createReader(readBuilder.newScan().plan())
                .forEachRemaining(r -> result.add(r.getString(1).toString()));
        assertThat(result).containsExactlyInAnyOrder("v2", "v2b");
    }

    @Test
    @EnabledIfSystemProperty(named = "run.e2e.tests", matches = "true")
    public void testCompressedGlobalIndexWrite() throws Exception {
        for (String compression : Arrays.asList("lz4", "lzo")) {
            writeCompressedGlobalIndexTable(
                    "btree", "test_btree_index_" + compression + "_fallback", compression);
            writeCompressedGlobalIndexTable(
                    "bitmap", "test_bitmap_index_" + compression + "_fallback", compression);
        }
    }

    private void testBtreeIndexWriteString() throws Exception {
        testBtreeIndexWriteGeneric(
                DataTypes.STRING(),
                "test_btree_index_string",
                BinaryString.fromString("k1"),
                BinaryString.fromString("k2"),
                BinaryString.fromString("k3"));
    }

    private void testBtreeIndexWriteInt() throws Exception {
        testBtreeIndexWriteGeneric(DataTypes.INT(), "test_btree_index_int", 100, 200, 300);
    }

    private void testBtreeIndexWriteBigInt() throws Exception {
        testBtreeIndexWriteGeneric(
                DataTypes.BIGINT(), "test_btree_index_bigint", 1000L, 2000L, 3000L);
    }

    private void testBtreeIndexWriteGeneric(
            DataType keyType, String tableName, Object key1, Object key2, Object key3)
            throws Exception {
        // create table
        RowType rowType =
                RowType.of(new DataType[] {keyType, DataTypes.STRING()}, new String[] {"k", "v"});
        Options options = new Options();
        Path tablePath = new Path(warehouse.toString() + "/default.db/" + tableName);
        options.set(PATH, tablePath.toString());
        options.set(ROW_TRACKING_ENABLED, true);
        options.set(DATA_EVOLUTION_ENABLED, true);
        options.set(GLOBAL_INDEX_ENABLED, true);
        TableSchema tableSchema =
                SchemaUtils.forceCommit(
                        new FileSystemSchemaManager(LocalFileIO.create(), tablePath),
                        new Schema(
                                rowType.getFields(),
                                Collections.emptyList(),
                                Collections.emptyList(),
                                options.toMap(),
                                ""));
        AppendOnlyFileStoreTable table =
                new AppendOnlyFileStoreTable(
                        FileIOFinder.find(tablePath),
                        tablePath,
                        tableSchema,
                        CatalogEnvironment.empty());

        // write data
        BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = writeBuilder.newWrite();
                BatchTableCommit commit = writeBuilder.newCommit()) {
            write.write(GenericRow.of(key1, BinaryString.fromString("v1")));
            write.write(GenericRow.of(key2, BinaryString.fromString("v2")));
            write.write(GenericRow.of(key3, BinaryString.fromString("v3")));
            commit.commit(write.prepareCommit());
        }

        // build index
        try (BatchTableCommit commit = writeBuilder.newCommit()) {
            commit.commit(buildSortedIndex(table, "btree", "k"));
        }

        // assert index
        List<IndexManifestEntry> indexEntries =
                table.indexManifestFileReader().read(table.latestSnapshot().get().indexManifest);
        assertThat(indexEntries)
                .singleElement()
                .matches(entry -> entry.indexFile().rowCount() == 3);

        // read index
        PredicateBuilder predicateBuilder = new PredicateBuilder(table.rowType());
        ReadBuilder readBuilder =
                table.newReadBuilder().withFilter(predicateBuilder.equal(0, key2));
        List<String> result = new ArrayList<>();
        readBuilder
                .newRead()
                .createReader(readBuilder.newScan().plan())
                .forEachRemaining(r -> result.add(r.getString(1).toString()));
        assertThat(result).containsOnly("v2");
    }

    private void writeCompressedGlobalIndexTable(
            String indexType, String tableName, String compression) throws Exception {
        RowType rowType =
                RowType.of(
                        new DataType[] {DataTypes.STRING(), DataTypes.STRING()},
                        new String[] {"k", "v"});
        Options options = new Options();
        Path tablePath = new Path(warehouse.toString() + "/default.db/" + tableName);
        LocalFileIO.create().delete(tablePath, true);
        options.set(PATH, tablePath.toString());
        options.set(ROW_TRACKING_ENABLED, true);
        options.set(DATA_EVOLUTION_ENABLED, true);
        options.set(GLOBAL_INDEX_ENABLED, true);
        if ("btree".equals(indexType)) {
            options.set(BTREE_INDEX_COMPRESSION, compression);
        } else {
            options.set(BITMAP_INDEX_COMPRESSION, compression);
        }

        TableSchema tableSchema =
                SchemaUtils.forceCommit(
                        new FileSystemSchemaManager(LocalFileIO.create(), tablePath),
                        new Schema(
                                rowType.getFields(),
                                Collections.emptyList(),
                                Collections.emptyList(),
                                options.toMap(),
                                ""));
        AppendOnlyFileStoreTable table =
                new AppendOnlyFileStoreTable(
                        FileIOFinder.find(tablePath),
                        tablePath,
                        tableSchema,
                        CatalogEnvironment.empty());

        BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = writeBuilder.newWrite();
                BatchTableCommit commit = writeBuilder.newCommit()) {
            for (int i = 0; i < 300; i++) {
                write.write(
                        GenericRow.of(
                                BinaryString.fromString(String.format("key-%03d", i)),
                                BinaryString.fromString("value-" + i)));
            }
            commit.commit(write.prepareCommit());
        }

        try (BatchTableCommit commit = writeBuilder.newCommit()) {
            commit.commit(buildSortedIndex(table, indexType, "k"));
        }

        List<IndexManifestEntry> indexEntries =
                table.indexManifestFileReader().read(table.latestSnapshot().get().indexManifest);
        assertThat(indexEntries)
                .singleElement()
                .matches(entry -> entry.indexFile().rowCount() == 300);

        PredicateBuilder predicateBuilder = new PredicateBuilder(table.rowType());
        ReadBuilder readBuilder =
                table.newReadBuilder()
                        .withFilter(
                                predicateBuilder.greaterOrEqual(
                                        0, BinaryString.fromString("key-295")));
        List<String> result = new ArrayList<>();
        readBuilder
                .newRead()
                .createReader(readBuilder.newScan().plan())
                .forEachRemaining(r -> result.add(r.getString(1).toString()));
        assertThat(result)
                .containsExactlyInAnyOrder(
                        "value-295", "value-296", "value-297", "value-298", "value-299");
    }

    private void testBtreeIndexWriteLarge() throws Exception {
        // create table
        RowType rowType =
                RowType.of(
                        new DataType[] {DataTypes.STRING(), DataTypes.STRING()},
                        new String[] {"k", "v"});
        Options options = new Options();
        Path tablePath = new Path(warehouse.toString() + "/default.db/test_btree_index_large");
        options.set(PATH, tablePath.toString());
        options.set(ROW_TRACKING_ENABLED, true);
        options.set(DATA_EVOLUTION_ENABLED, true);
        options.set(GLOBAL_INDEX_ENABLED, true);
        options.set(BTREE_INDEX_COMPRESSION, "zstd");
        TableSchema tableSchema =
                SchemaUtils.forceCommit(
                        new FileSystemSchemaManager(LocalFileIO.create(), tablePath),
                        new Schema(
                                rowType.getFields(),
                                Collections.emptyList(),
                                Collections.emptyList(),
                                options.toMap(),
                                ""));
        AppendOnlyFileStoreTable table =
                new AppendOnlyFileStoreTable(
                        FileIOFinder.find(tablePath),
                        tablePath,
                        tableSchema,
                        CatalogEnvironment.empty());

        // write data
        BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = writeBuilder.newWrite();
                BatchTableCommit commit = writeBuilder.newCommit()) {
            for (int i = 0; i < 2000; i++) {
                write.write(
                        GenericRow.of(
                                BinaryString.fromString("k" + i),
                                BinaryString.fromString("v" + i)));
            }
            commit.commit(write.prepareCommit());
        }

        // build index
        try (BatchTableCommit commit = writeBuilder.newCommit()) {
            commit.commit(buildSortedIndex(table, "btree", "k"));
        }

        // assert index
        List<IndexManifestEntry> indexEntries =
                table.indexManifestFileReader().read(table.latestSnapshot().get().indexManifest);
        assertThat(indexEntries)
                .singleElement()
                .matches(entry -> entry.indexFile().rowCount() == 2000);

        // read index
        PredicateBuilder predicateBuilder = new PredicateBuilder(table.rowType());
        ReadBuilder readBuilder =
                table.newReadBuilder()
                        .withFilter(predicateBuilder.equal(0, BinaryString.fromString("k2")));
        List<String> result = new ArrayList<>();
        readBuilder
                .newRead()
                .createReader(readBuilder.newScan().plan())
                .forEachRemaining(r -> result.add(r.getString(1).toString()));
        assertThat(result).containsOnly("v2");
    }

    private void testBtreeIndexWriteNull() throws Exception {
        // create table
        RowType rowType =
                RowType.of(
                        new DataType[] {DataTypes.STRING(), DataTypes.STRING()},
                        new String[] {"k", "v"});
        Options options = new Options();
        Path tablePath = new Path(warehouse.toString() + "/default.db/test_btree_index_null");
        options.set(PATH, tablePath.toString());
        options.set(ROW_TRACKING_ENABLED, true);
        options.set(DATA_EVOLUTION_ENABLED, true);
        options.set(GLOBAL_INDEX_ENABLED, true);
        TableSchema tableSchema =
                SchemaUtils.forceCommit(
                        new FileSystemSchemaManager(LocalFileIO.create(), tablePath),
                        new Schema(
                                rowType.getFields(),
                                Collections.emptyList(),
                                Collections.emptyList(),
                                options.toMap(),
                                ""));
        AppendOnlyFileStoreTable table =
                new AppendOnlyFileStoreTable(
                        FileIOFinder.find(tablePath),
                        tablePath,
                        tableSchema,
                        CatalogEnvironment.empty());

        // write data
        BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = writeBuilder.newWrite();
                BatchTableCommit commit = writeBuilder.newCommit()) {
            write.write(
                    GenericRow.of(BinaryString.fromString("k1"), BinaryString.fromString("v1")));
            write.write(
                    GenericRow.of(BinaryString.fromString("k2"), BinaryString.fromString("v2")));
            write.write(GenericRow.of(null, BinaryString.fromString("v3")));
            write.write(
                    GenericRow.of(BinaryString.fromString("k4"), BinaryString.fromString("v4")));
            write.write(GenericRow.of(null, BinaryString.fromString("v5")));
            commit.commit(write.prepareCommit());
        }

        // build index
        try (BatchTableCommit commit = writeBuilder.newCommit()) {
            commit.commit(buildSortedIndex(table, "btree", "k"));
        }

        // assert index
        List<IndexManifestEntry> indexEntries =
                table.indexManifestFileReader().read(table.latestSnapshot().get().indexManifest);
        assertThat(indexEntries)
                .singleElement()
                .matches(entry -> entry.indexFile().rowCount() == 5);

        // read index is null
        PredicateBuilder predicateBuilder = new PredicateBuilder(table.rowType());
        ReadBuilder readBuilder = table.newReadBuilder().withFilter(predicateBuilder.isNull(0));
        List<String> result = new ArrayList<>();
        readBuilder
                .newRead()
                .createReader(readBuilder.newScan().plan())
                .forEachRemaining(r -> result.add(r.getString(1).toString()));
        assertThat(result).containsExactlyInAnyOrder("v3", "v5");
    }

    @Test
    @EnabledIfSystemProperty(named = "run.e2e.tests", matches = "true")
    public void testJavaWriteCompressedTextAppendTable() throws Exception {
        for (String format : Arrays.asList("json", "csv")) {
            String tableName = "mixed_test_append_tablej_" + format + "_gz";
            Identifier identifier = identifier(tableName);
            Schema schema =
                    Schema.newBuilder()
                            .column("id", DataTypes.INT())
                            .column("name", DataTypes.STRING())
                            .column("value", DataTypes.DOUBLE())
                            .option("file.format", format)
                            .option("file.compression", "gzip")
                            .option("bucket", "-1")
                            .build();

            catalog.createTable(identifier, schema, true);
            Table table = catalog.getTable(identifier);
            FileStoreTable fileStoreTable = (FileStoreTable) table;

            BatchWriteBuilder writeBuilder = fileStoreTable.newBatchWriteBuilder();
            try (BatchTableWrite write = writeBuilder.newWrite();
                    BatchTableCommit commit = writeBuilder.newCommit()) {
                write.write(GenericRow.of(1, BinaryString.fromString("Apple"), 1.5));
                write.write(GenericRow.of(2, BinaryString.fromString("Banana"), 0.8));
                write.write(GenericRow.of(3, BinaryString.fromString("Carrot"), 0.6));
                commit.commit(write.prepareCommit());
            }

            List<Split> splits =
                    new ArrayList<>(fileStoreTable.newSnapshotReader().read().dataSplits());
            TableRead read = fileStoreTable.newRead();
            List<String> res =
                    getResult(
                            read,
                            splits,
                            row -> DataFormatTestUtil.toStringNoRowKind(row, table.rowType()));
            assertThat(res).hasSize(3);
        }
    }

    @Test
    @EnabledIfSystemProperty(named = "run.e2e.tests", matches = "true")
    public void testJavaWriteVectorAppendTable() throws Exception {
        Identifier identifier = identifier("mixed_test_vector_append_tablej_avro");
        catalog.dropTable(identifier, true);
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("embedding", DataTypes.VECTOR(3, DataTypes.FLOAT()))
                        .column("label", DataTypes.STRING())
                        .option("file.format", "avro")
                        .option("bucket", "-1")
                        .build();

        catalog.createTable(identifier, schema, true);
        FileStoreTable table = (FileStoreTable) catalog.getTable(identifier);

        BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = writeBuilder.newWrite();
                BatchTableCommit commit = writeBuilder.newCommit()) {
            write.write(
                    GenericRow.of(
                            1,
                            BinaryVector.fromPrimitiveArray(new float[] {1.0f, 2.0f, 3.0f}),
                            BinaryString.fromString("first")));
            write.write(
                    GenericRow.of(
                            2,
                            BinaryVector.fromPrimitiveArray(new float[] {4.0f, 5.0f, 6.0f}),
                            BinaryString.fromString("second")));
            write.write(
                    GenericRow.of(
                            3,
                            BinaryVector.fromPrimitiveArray(new float[] {-1.0f, 0.5f, 2.5f}),
                            BinaryString.fromString("third")));
            commit.commit(write.prepareCommit());
        }

        List<Split> splits = new ArrayList<>(table.newSnapshotReader().read().dataSplits());
        TableRead read = table.newRead();
        List<String> res =
                getResult(
                        read,
                        splits,
                        row -> DataFormatTestUtil.toStringNoRowKind(row, table.rowType()));
        assertThat(res)
                .containsExactlyInAnyOrder(
                        "1, [1.0, 2.0, 3.0], first",
                        "2, [4.0, 5.0, 6.0], second",
                        "3, [-1.0, 0.5, 2.5], third");
    }

    @Test
    @EnabledIfSystemProperty(named = "run.e2e.tests", matches = "true")
    public void testBlobWriteAlterCompact() throws Exception {
        Identifier identifier = identifier("blob_alter_compact_test");
        catalog.dropTable(identifier, true);
        Schema schema =
                Schema.newBuilder()
                        .column("f0", DataTypes.INT())
                        .column("f1", DataTypes.STRING())
                        .column("f2", DataTypes.BLOB())
                        .option("target-file-size", "100 MB")
                        .option("row-tracking.enabled", "true")
                        .option("data-evolution.enabled", "true")
                        .option("compaction.min.file-num", "2")
                        .option("bucket", "-1")
                        .build();
        catalog.createTable(identifier, schema, false);

        byte[] blobBytes = new byte[1024];
        new java.util.Random(42).nextBytes(blobBytes);

        // Batch 1: write with schemaId=0
        FileStoreTable table = (FileStoreTable) catalog.getTable(identifier);
        StreamTableWrite write =
                table.newStreamWriteBuilder().withCommitUser(commitUser).newWrite();
        StreamTableCommit commit = table.newCommit(commitUser);
        for (int i = 0; i < 100; i++) {
            write.write(
                    GenericRow.of(
                            1,
                            BinaryString.fromString("batch1"),
                            new org.apache.paimon.data.BlobData(blobBytes)));
        }
        commit.commit(0, write.prepareCommit(false, 0));

        // ALTER TABLE SET -> schemaId becomes 1
        catalog.alterTable(
                identifier,
                org.apache.paimon.schema.SchemaChange.setOption("snapshot.num-retained.min", "5"),
                false);

        // Batch 2: write with schemaId=1
        table = (FileStoreTable) catalog.getTable(identifier);
        write = table.newStreamWriteBuilder().withCommitUser(commitUser).newWrite();
        commit = table.newCommit(commitUser);
        for (int i = 0; i < 100; i++) {
            write.write(
                    GenericRow.of(
                            2,
                            BinaryString.fromString("batch2"),
                            new org.apache.paimon.data.BlobData(blobBytes)));
        }
        commit.commit(1, write.prepareCommit(false, 1));
        write.close();
        commit.close();

        // Compact
        table = (FileStoreTable) catalog.getTable(identifier);
        org.apache.paimon.append.dataevolution.DataEvolutionCompactCoordinator coordinator =
                new org.apache.paimon.append.dataevolution.DataEvolutionCompactCoordinator(
                        table, false, false, table.latestSnapshot().get());
        List<org.apache.paimon.append.dataevolution.DataEvolutionCompactTask> tasks =
                coordinator.plan();
        assertThat(tasks.size()).isGreaterThan(0);
        List<org.apache.paimon.table.sink.CommitMessage> compactMessages = new ArrayList<>();
        for (org.apache.paimon.append.dataevolution.DataEvolutionCompactTask task : tasks) {
            compactMessages.add(task.doCompact(table, commitUser));
        }
        StreamTableCommit compactCommit = table.newCommit(commitUser);
        compactCommit.commit(2, compactMessages);
        compactCommit.close();

        FileStoreTable readTable = (FileStoreTable) catalog.getTable(identifier);
        List<Split> splits = new ArrayList<>(readTable.newSnapshotReader().read().dataSplits());
        TableRead read = readTable.newRead();
        RowType rowType = readTable.rowType();
        List<String> res = getResult(read, splits, row -> internalRowToString(row, rowType));
        assertThat(res).hasSize(200);
    }

    // Helper method from TableTestBase
    protected Identifier identifier(String tableName) {
        return new Identifier(database, tableName);
    }

    protected FileStoreTable createFileStoreTable(Consumer<Options> configure, Path tablePath)
            throws Exception {
        RowType rowType =
                RowType.of(
                        new DataType[] {DataTypes.INT(), DataTypes.INT(), DataTypes.BIGINT()},
                        new String[] {"pt", "a", "b"});
        Options options = new Options();
        options.set(PATH, tablePath.toString());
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
        return new PrimaryKeyFileStoreTable(
                FileIOFinder.find(tablePath), tablePath, tableSchema, CatalogEnvironment.empty());
    }

    private static InternalRow createRow7Cols(
            int id,
            String name,
            String category,
            double value,
            long ts,
            long tsLtz,
            int timeMillis,
            byte[] binData,
            String metadataSource,
            long metadataCreatedAt,
            String city,
            String country) {
        GenericRow locationRow =
                GenericRow.of(BinaryString.fromString(city), BinaryString.fromString(country));
        GenericRow metadataRow =
                GenericRow.of(
                        BinaryString.fromString(metadataSource), metadataCreatedAt, locationRow);
        return GenericRow.of(
                id,
                BinaryString.fromString(name),
                BinaryString.fromString(category),
                value,
                org.apache.paimon.data.Timestamp.fromEpochMillis(ts),
                org.apache.paimon.data.Timestamp.fromEpochMillis(tsLtz),
                timeMillis,
                binData,
                metadataRow);
    }

    protected GenericRow createRow3Cols(Object... values) {
        return GenericRow.of(values[0], values[1], values[2]);
    }

    protected GenericRow createRow3ColsWithKind(RowKind rowKind, Object... values) {
        return GenericRow.ofKind(rowKind, values[0], values[1], values[2]);
    }

    /** Java writes a ROW-format append-only table for Python to read (Java→Python E2E). */
    @Test
    @EnabledIfSystemProperty(named = "run.e2e.tests", matches = "true")
    public void testJavaWriteRowAppendTable() throws Exception {
        Identifier identifier = identifier("mixed_test_append_tablej_row");
        catalog.dropTable(identifier, true);
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("name", DataTypes.STRING())
                        .column("value", DataTypes.DOUBLE())
                        .option("file.format", "row")
                        .option("bucket", "-1")
                        .build();

        catalog.createTable(identifier, schema, false);
        FileStoreTable table = (FileStoreTable) catalog.getTable(identifier);

        BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = writeBuilder.newWrite();
                BatchTableCommit commit = writeBuilder.newCommit()) {
            write.write(GenericRow.of(1, BinaryString.fromString("Apple"), 1.5));
            write.write(GenericRow.of(2, BinaryString.fromString("Banana"), 0.8));
            write.write(GenericRow.of(3, BinaryString.fromString("Carrot"), 0.6));
            write.write(GenericRow.of(4, BinaryString.fromString("Broccoli"), 1.2));
            write.write(GenericRow.of(5, BinaryString.fromString("Chicken"), 5.0));
            write.write(GenericRow.of(6, BinaryString.fromString("Beef"), 8.0));
            commit.commit(write.prepareCommit());
        }

        List<Split> splits = new ArrayList<>(table.newSnapshotReader().read().dataSplits());
        TableRead read = table.newRead();
        List<String> res =
                getResult(
                        read,
                        splits,
                        row -> DataFormatTestUtil.toStringNoRowKind(row, table.rowType()));
        assertThat(res).hasSize(6);
        LOG.info("testJavaWriteRowAppendTable: wrote and read back {} ROW-format rows", res.size());
    }

    /**
     * Java writes a partial-update table with 'partial-update.preserve-delete-boundary', which
     * PyPaimon must reject (Java→Python E2E).
     */
    @Test
    @EnabledIfSystemProperty(named = "run.e2e.tests", matches = "true")
    public void testJavaWritePreserveDeleteBoundaryTable() throws Exception {
        Identifier identifier = identifier("mixed_test_preserve_delete_boundary_tablej");
        catalog.dropTable(identifier, true);
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("a", DataTypes.INT())
                        .column("b", DataTypes.INT())
                        .column("op", DataTypes.STRING())
                        .primaryKey("id")
                        .option("bucket", "1")
                        .option("merge-engine", "partial-update")
                        .option("partial-update.remove-record-on-delete", "true")
                        .option("partial-update.preserve-delete-boundary", "true")
                        .option("rowkind.field", "op")
                        .build();
        catalog.createTable(identifier, schema, false);
        FileStoreTable table = (FileStoreTable) catalog.getTable(identifier);

        // id 1: a user UPDATE_AFTER is an ordinary patch, id 2: a delete then an insert
        writeRows(
                table,
                GenericRow.of(1, 10, 10, BinaryString.fromString("+I")),
                GenericRow.of(2, 10, 10, BinaryString.fromString("+I")));
        writeRows(
                table,
                GenericRow.of(1, 20, null, BinaryString.fromString("+U")),
                GenericRow.of(2, 10, 10, BinaryString.fromString("-D")),
                GenericRow.of(2, 20, null, BinaryString.fromString("+I")));

        List<String> res =
                getResult(
                        table.newRead(),
                        new ArrayList<>(table.newSnapshotReader().read().dataSplits()),
                        row -> DataFormatTestUtil.toStringNoRowKind(row, table.rowType()));
        assertThat(res).containsExactlyInAnyOrder("1, 20, 10, +U", "2, 20, NULL, +I");
    }

    private void writeRows(FileStoreTable table, GenericRow... rows) throws Exception {
        BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = writeBuilder.newWrite();
                BatchTableCommit commit = writeBuilder.newCommit()) {
            for (GenericRow row : rows) {
                write.write(row);
            }
            commit.commit(write.prepareCommit());
        }
    }

    /** Java reads a ROW-format append-only table written by Python (Python→Java E2E). */
    @Test
    @EnabledIfSystemProperty(named = "run.e2e.tests", matches = "true")
    public void testReadRowAppendTable() throws Exception {
        Identifier identifier = identifier("mixed_test_append_tablep_row");
        Table table = catalog.getTable(identifier);
        FileStoreTable fileStoreTable = (FileStoreTable) table;
        List<Split> splits =
                new ArrayList<>(fileStoreTable.newSnapshotReader().read().dataSplits());
        TableRead read = fileStoreTable.newRead();
        List<String> res =
                getResult(
                        read,
                        splits,
                        row -> DataFormatTestUtil.toStringNoRowKind(row, table.rowType()));
        assertThat(res).hasSize(6);
        LOG.info(
                "testReadRowAppendTable: Java read {} ROW-format rows written by Python",
                res.size());
    }

    /** Java writes an ARRAY&lt;BLOB&gt; table for Python to read. */
    @Test
    @EnabledIfSystemProperty(named = "run.e2e.tests", matches = "true")
    public void testJavaWriteArrayBlobTable() throws Exception {
        Identifier identifier = identifier("array_blob_java_test");
        catalog.dropTable(identifier, true);
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("payloads", DataTypes.ARRAY(DataTypes.BLOB()))
                        .option(ROW_TRACKING_ENABLED.key(), "true")
                        .option(DATA_EVOLUTION_ENABLED.key(), "true")
                        .option(BUCKET.key(), "-1")
                        .build();
        catalog.createTable(identifier, schema, false);

        FileStoreTable table = (FileStoreTable) catalog.getTable(identifier);
        BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = writeBuilder.newWrite();
                BatchTableCommit commit = writeBuilder.newCommit()) {
            write.write(
                    GenericRow.of(
                            1,
                            new GenericArray(
                                    new Object[] {
                                        new BlobData("java-alpha".getBytes(StandardCharsets.UTF_8)),
                                        null,
                                        new BlobData(new byte[0])
                                    })));
            write.write(GenericRow.of(2, new GenericArray(new Object[0])));
            write.write(GenericRow.of(3, null));
            write.write(
                    GenericRow.of(
                            4,
                            new GenericArray(
                                    new Object[] {
                                        new BlobData("java-omega".getBytes(StandardCharsets.UTF_8))
                                    })));
            commit.commit(write.prepareCommit());
        }

        assertArrayBlobRows(readArrayBlobRows(table), "java-alpha", "java-omega");
    }

    /** Java reads an ARRAY&lt;BLOB&gt; table written by Python. */
    @Test
    @EnabledIfSystemProperty(named = "run.e2e.tests", matches = "true")
    public void testJavaReadArrayBlobTable() throws Exception {
        FileStoreTable table =
                (FileStoreTable) catalog.getTable(identifier("array_blob_python_test"));
        assertArrayBlobRows(readArrayBlobRows(table), "python-alpha", "python-omega");
    }

    private Map<Integer, List<byte[]>> readArrayBlobRows(FileStoreTable table) throws Exception {
        Map<Integer, List<byte[]>> rows = new HashMap<>();
        List<Split> splits = new ArrayList<>(table.newSnapshotReader().read().dataSplits());
        try (org.apache.paimon.reader.RecordReader<InternalRow> reader =
                table.newRead().createReader(splits)) {
            reader.forEachRemaining(
                    row -> {
                        int id = row.getInt(0);
                        if (row.isNullAt(1)) {
                            rows.put(id, null);
                            return;
                        }

                        InternalArray array = row.getArray(1);
                        List<byte[]> values = new ArrayList<>(array.size());
                        for (int i = 0; i < array.size(); i++) {
                            values.add(array.isNullAt(i) ? null : array.getBlob(i).toData());
                        }
                        rows.put(id, values);
                    });
        }
        return rows;
    }

    private void assertArrayBlobRows(
            Map<Integer, List<byte[]>> rows, String firstValue, String lastValue) {
        assertThat(rows).containsOnlyKeys(1, 2, 3, 4);
        assertThat(rows.get(1)).hasSize(3);
        assertThat(rows.get(1).get(0)).isEqualTo(firstValue.getBytes(StandardCharsets.UTF_8));
        assertThat(rows.get(1).get(1)).isNull();
        assertThat(rows.get(1).get(2)).isEmpty();
        assertThat(rows.get(2)).isEmpty();
        assertThat(rows.get(3)).isNull();
        assertThat(rows.get(4)).hasSize(1);
        assertThat(rows.get(4).get(0)).isEqualTo(lastValue.getBytes(StandardCharsets.UTF_8));
    }

    /** Java writes MAP&lt;K, BLOB&gt; columns for Python to read. */
    @Test
    @EnabledIfSystemProperty(named = "run.e2e.tests", matches = "true")
    public void testJavaWriteMapBlobTable() throws Exception {
        Identifier identifier = identifier("map_blob_java_test");
        catalog.dropTable(identifier, true);
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("payloads", DataTypes.MAP(DataTypes.INT(), DataTypes.BLOB()))
                        .column(
                                "boolean_payloads",
                                DataTypes.MAP(DataTypes.BOOLEAN(), DataTypes.BLOB()))
                        .column(
                                "compact_decimal_payloads",
                                DataTypes.MAP(DataTypes.DECIMAL(10, 2), DataTypes.BLOB()))
                        .column(
                                "high_decimal_payloads",
                                DataTypes.MAP(DataTypes.DECIMAL(20, 2), DataTypes.BLOB()))
                        .column("date_payloads", DataTypes.MAP(DataTypes.DATE(), DataTypes.BLOB()))
                        .column("time_payloads", DataTypes.MAP(DataTypes.TIME(3), DataTypes.BLOB()))
                        .column(
                                "binary_payloads",
                                DataTypes.MAP(DataTypes.BINARY(4), DataTypes.BLOB()))
                        .column(
                                "varbinary_payloads",
                                DataTypes.MAP(DataTypes.VARBINARY(8), DataTypes.BLOB()))
                        .option(ROW_TRACKING_ENABLED.key(), "true")
                        .option(DATA_EVOLUTION_ENABLED.key(), "true")
                        .option(BUCKET.key(), "-1")
                        .build();
        catalog.createTable(identifier, schema, false);

        Map<Object, Object> first = new LinkedHashMap<>();
        first.put(1, new BlobData("java-alpha".getBytes(StandardCharsets.UTF_8)));
        first.put(2, null);
        first.put(3, new BlobData(new byte[0]));
        Map<Object, Object> last = new LinkedHashMap<>();
        last.put(4, new BlobData("java-omega".getBytes(StandardCharsets.UTF_8)));
        Map<Object, Object> booleanPayloads = new LinkedHashMap<>();
        booleanPayloads.put(true, new BlobData("java-boolean".getBytes(StandardCharsets.UTF_8)));
        Map<Object, Object> compactDecimalPayloads = new LinkedHashMap<>();
        compactDecimalPayloads.put(
                Decimal.fromBigDecimal(new BigDecimal("12.34"), 10, 2),
                new BlobData("java-compact-decimal".getBytes(StandardCharsets.UTF_8)));
        Map<Object, Object> highDecimalPayloads = new LinkedHashMap<>();
        highDecimalPayloads.put(
                Decimal.fromBigDecimal(new BigDecimal("123456789012345678.90"), 20, 2),
                new BlobData("java-high-decimal".getBytes(StandardCharsets.UTF_8)));
        Map<Object, Object> datePayloads = new LinkedHashMap<>();
        datePayloads.put(-1, new BlobData("java-date".getBytes(StandardCharsets.UTF_8)));
        Map<Object, Object> timePayloads = new LinkedHashMap<>();
        timePayloads.put(45_296_789, new BlobData("java-time".getBytes(StandardCharsets.UTF_8)));
        Map<Object, Object> binaryPayloads = new LinkedHashMap<>();
        binaryPayloads.put(
                new byte[] {0, (byte) 0xff, 1, 2},
                new BlobData("java-binary".getBytes(StandardCharsets.UTF_8)));
        Map<Object, Object> varbinaryPayloads = new LinkedHashMap<>();
        varbinaryPayloads.put(
                new byte[0], new BlobData("java-varbinary".getBytes(StandardCharsets.UTF_8)));

        FileStoreTable table = (FileStoreTable) catalog.getTable(identifier);
        BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = writeBuilder.newWrite();
                BatchTableCommit commit = writeBuilder.newCommit()) {
            write.write(
                    GenericRow.of(
                            1,
                            new GenericMap(first),
                            new GenericMap(booleanPayloads),
                            new GenericMap(compactDecimalPayloads),
                            new GenericMap(highDecimalPayloads),
                            new GenericMap(datePayloads),
                            new GenericMap(timePayloads),
                            new GenericMap(binaryPayloads),
                            new GenericMap(varbinaryPayloads)));
            write.write(
                    GenericRow.of(
                            2,
                            new GenericMap(Collections.emptyMap()),
                            null,
                            null,
                            null,
                            null,
                            null,
                            null,
                            null));
            write.write(GenericRow.of(3, null, null, null, null, null, null, null, null));
            write.write(
                    GenericRow.of(
                            4, new GenericMap(last), null, null, null, null, null, null, null));
            commit.commit(write.prepareCommit());
        }

        assertMapBlobRows(readMapBlobRows(table), "java-alpha", "java-omega");
        assertAdditionalMapBlobKeyTypes(table, "java");
    }

    /** Java reads MAP&lt;K, BLOB&gt; columns written by Python. */
    @Test
    @EnabledIfSystemProperty(named = "run.e2e.tests", matches = "true")
    public void testJavaReadMapBlobTable() throws Exception {
        FileStoreTable table =
                (FileStoreTable) catalog.getTable(identifier("map_blob_python_test"));
        assertMapBlobRows(readMapBlobRows(table), "python-alpha", "python-omega");
        assertAdditionalMapBlobKeyTypes(table, "python");
    }

    /** Java writes shared-shredding MAP columns for Python to read. */
    @Test
    @EnabledIfSystemProperty(named = "run.e2e.tests", matches = "true")
    public void testJavaWriteSharedShreddingMapTable() throws Exception {
        for (String format : Arrays.asList("parquet", "orc")) {
            Identifier identifier = identifier("shared_shredding_map_java_test_" + format);
            catalog.dropTable(identifier, true);
            Schema schema =
                    Schema.newBuilder()
                            .column("id", DataTypes.INT())
                            .column(
                                    "metrics",
                                    DataTypes.MAP(DataTypes.STRING().notNull(), DataTypes.BIGINT()))
                            .option(BUCKET.key(), "-1")
                            .option(CoreOptions.FILE_FORMAT.key(), format)
                            .option(CoreOptions.WRITE_ONLY.key(), "true")
                            .option("fields.metrics.map.storage-layout", "shared-shredding")
                            .option("fields.metrics.map.shared-shredding.max-columns", "2")
                            .build();
            catalog.createTable(identifier, schema, false);

            Map<Object, Object> first = new LinkedHashMap<>();
            first.put(BinaryString.fromString("hot"), 10L);
            first.put(BinaryString.fromString("warm"), 20L);
            first.put(BinaryString.fromString("overflow"), 30L);
            Map<Object, Object> second = new LinkedHashMap<>();
            second.put(BinaryString.fromString("hot"), null);
            second.put(BinaryString.fromString("new"), 40L);

            FileStoreTable table = (FileStoreTable) catalog.getTable(identifier);
            BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
            try (BatchTableWrite write = writeBuilder.newWrite();
                    BatchTableCommit commit = writeBuilder.newCommit()) {
                write.write(GenericRow.of(1, new GenericMap(first)));
                write.write(GenericRow.of(2, new GenericMap(second)));
                write.write(GenericRow.of(3, new GenericMap(Collections.emptyMap())));
                write.write(GenericRow.of(4, null));
                commit.commit(write.prepareCommit());
            }

            Map<Object, Object> later = new LinkedHashMap<>();
            later.put(BinaryString.fromString("late"), 50L);
            later.put(BinaryString.fromString("hot"), 60L);
            table = (FileStoreTable) catalog.getTable(identifier);
            writeBuilder = table.newBatchWriteBuilder();
            try (BatchTableWrite write = writeBuilder.newWrite();
                    BatchTableCommit commit = writeBuilder.newCommit()) {
                write.write(GenericRow.of(5, new GenericMap(later)));
                commit.commit(write.prepareCommit());
            }
        }
    }

    /** Java reads shared-shredding MAP columns written by Python. */
    @Test
    @EnabledIfSystemProperty(named = "run.e2e.tests", matches = "true")
    public void testJavaReadSharedShreddingMapTable() throws Exception {
        FileStoreTable table =
                (FileStoreTable)
                        catalog.getTable(identifier("shared_shredding_map_python_test_parquet"));
        Map<Integer, Map<String, Long>> rows = new HashMap<>();
        List<Split> splits = new ArrayList<>(table.newSnapshotReader().read().dataSplits());
        try (org.apache.paimon.reader.RecordReader<InternalRow> reader =
                table.newRead().createReader(splits)) {
            reader.forEachRemaining(
                    row -> {
                        int id = row.getInt(0);
                        for (int column = 2; column <= 3; column++) {
                            if (id == 3) {
                                assertThat(row.isNullAt(column)).isTrue();
                            } else {
                                InternalMap required = row.getMap(column);
                                assertThat(required.size()).isEqualTo(id == 2 ? 0 : 1);
                                if (id != 2) {
                                    InternalArray values = required.valueArray();
                                    long value =
                                            column == 2
                                                    ? values.getLong(0)
                                                    : values.getRow(0, 1).getLong(0);
                                    assertThat(value).isEqualTo(id == 1 ? 1L : 2L);
                                }
                            }
                        }
                        if (row.isNullAt(1)) {
                            rows.put(id, null);
                            return;
                        }
                        InternalMap map = row.getMap(1);
                        InternalArray keys = map.keyArray();
                        InternalArray values = map.valueArray();
                        Map<String, Long> converted = new LinkedHashMap<>();
                        for (int i = 0; i < map.size(); i++) {
                            converted.put(
                                    keys.getString(i).toString(),
                                    values.isNullAt(i) ? null : values.getLong(i));
                        }
                        rows.put(id, converted);
                    });
        }

        assertThat(rows).containsOnlyKeys(1, 2, 3, 4);
        assertThat(rows.get(1))
                .containsOnlyKeys("hot", "warm", "overflow")
                .containsEntry("hot", 10L)
                .containsEntry("warm", 20L)
                .containsEntry("overflow", 30L);
        assertThat(rows.get(2))
                .containsOnlyKeys("hot", "new")
                .containsEntry("hot", null)
                .containsEntry("new", 40L);
        assertThat(rows.get(3)).isEmpty();
        assertThat(rows.get(4)).isNull();
    }

    private Map<Integer, Map<Integer, byte[]>> readMapBlobRows(FileStoreTable table)
            throws Exception {
        Map<Integer, Map<Integer, byte[]>> rows = new HashMap<>();
        List<Split> splits = new ArrayList<>(table.newSnapshotReader().read().dataSplits());
        try (org.apache.paimon.reader.RecordReader<InternalRow> reader =
                table.newRead().createReader(splits)) {
            reader.forEachRemaining(
                    row -> {
                        int id = row.getInt(0);
                        if (row.isNullAt(1)) {
                            rows.put(id, null);
                            return;
                        }

                        InternalMap map = row.getMap(1);
                        InternalArray keys = map.keyArray();
                        InternalArray values = map.valueArray();
                        Map<Integer, byte[]> converted = new HashMap<>();
                        for (int i = 0; i < map.size(); i++) {
                            converted.put(
                                    keys.getInt(i),
                                    values.isNullAt(i) ? null : values.getBlob(i).toData());
                        }
                        rows.put(id, converted);
                    });
        }
        return rows;
    }

    private void assertMapBlobRows(
            Map<Integer, Map<Integer, byte[]>> rows, String firstValue, String lastValue) {
        assertThat(rows).containsOnlyKeys(1, 2, 3, 4);
        assertThat(rows.get(1)).containsOnlyKeys(1, 2, 3);
        assertThat(rows.get(1).get(1)).isEqualTo(firstValue.getBytes(StandardCharsets.UTF_8));
        assertThat(rows.get(1).get(2)).isNull();
        assertThat(rows.get(1).get(3)).isEmpty();
        assertThat(rows.get(2)).isEmpty();
        assertThat(rows.get(3)).isNull();
        assertThat(rows.get(4)).containsOnlyKeys(4);
        assertThat(rows.get(4).get(4)).isEqualTo(lastValue.getBytes(StandardCharsets.UTF_8));
    }

    private void assertAdditionalMapBlobKeyTypes(FileStoreTable table, String valuePrefix)
            throws Exception {
        boolean[] found = new boolean[1];
        List<Split> splits = new ArrayList<>(table.newSnapshotReader().read().dataSplits());
        try (org.apache.paimon.reader.RecordReader<InternalRow> reader =
                table.newRead().createReader(splits)) {
            reader.forEachRemaining(
                    row -> {
                        if (row.getInt(0) != 1) {
                            return;
                        }
                        found[0] = true;

                        InternalMap booleanMap = row.getMap(2);
                        assertThat(booleanMap.keyArray().getBoolean(0)).isTrue();
                        assertSingleBlobValue(booleanMap, valuePrefix + "-boolean");

                        InternalMap compactDecimalMap = row.getMap(3);
                        assertThat(compactDecimalMap.keyArray().getDecimal(0, 10, 2).toBigDecimal())
                                .isEqualByComparingTo("12.34");
                        assertSingleBlobValue(compactDecimalMap, valuePrefix + "-compact-decimal");

                        InternalMap highDecimalMap = row.getMap(4);
                        assertThat(highDecimalMap.keyArray().getDecimal(0, 20, 2).toBigDecimal())
                                .isEqualByComparingTo("123456789012345678.90");
                        assertSingleBlobValue(highDecimalMap, valuePrefix + "-high-decimal");

                        InternalMap dateMap = row.getMap(5);
                        assertThat(dateMap.keyArray().getInt(0)).isEqualTo(-1);
                        assertSingleBlobValue(dateMap, valuePrefix + "-date");

                        InternalMap timeMap = row.getMap(6);
                        assertThat(timeMap.keyArray().getInt(0)).isEqualTo(45_296_789);
                        assertSingleBlobValue(timeMap, valuePrefix + "-time");

                        GenericMap binaryMap = (GenericMap) row.getMap(7);
                        byte[] binaryKey = new byte[] {0, (byte) 0xff, 1, 2};
                        assertThat(binaryMap.keyArray().getBinary(0)).isEqualTo(binaryKey);
                        assertThat(binaryMap.contains(binaryKey)).isTrue();
                        assertThat(((Blob) binaryMap.get(binaryKey)).toData())
                                .isEqualTo(
                                        (valuePrefix + "-binary").getBytes(StandardCharsets.UTF_8));
                        assertThat(binaryMap.size()).isOne();

                        InternalMap varbinaryMap = row.getMap(8);
                        assertThat(varbinaryMap.keyArray().getBinary(0)).isEmpty();
                        assertSingleBlobValue(varbinaryMap, valuePrefix + "-varbinary");
                    });
        }
        assertThat(found[0]).isTrue();
    }

    private void assertSingleBlobValue(InternalMap map, String expectedValue) {
        assertThat(map.size()).isOne();
        assertThat(map.valueArray().getBlob(0).toData())
                .isEqualTo(expectedValue.getBytes(StandardCharsets.UTF_8));
    }

    /** Java writes a VARIANT-column table for Python to read (Java→Python E2E). */
    @Test
    @EnabledIfSystemProperty(named = "run.e2e.tests", matches = "true")
    public void testJavaWriteVariantTable() throws Exception {
        Identifier identifier = identifier("variant_test");
        catalog.dropTable(identifier, true);
        Schema schema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("name", DataTypes.STRING())
                        .column("payload", DataTypes.VARIANT())
                        .option("bucket", "-1")
                        .build();
        catalog.createTable(identifier, schema, false);

        FileStoreTable table = (FileStoreTable) catalog.getTable(identifier);
        BatchWriteBuilder writeBuilder = table.newBatchWriteBuilder();
        try (BatchTableWrite write = writeBuilder.newWrite();
                BatchTableCommit commit = writeBuilder.newCommit()) {
            write.write(
                    GenericRow.of(
                            1,
                            BinaryString.fromString("Alice"),
                            GenericVariant.fromJson("{\"age\":30,\"city\":\"Beijing\"}")));
            write.write(
                    GenericRow.of(
                            2,
                            BinaryString.fromString("Bob"),
                            GenericVariant.fromJson("{\"age\":25,\"city\":\"Shanghai\"}")));
            write.write(
                    GenericRow.of(
                            3,
                            BinaryString.fromString("Carol"),
                            GenericVariant.fromJson("[1,2,3]")));

            // Scalar DATE/TIMESTAMP/TIMESTAMP_NTZ/UUID values for cross-language compatibility.
            GenericVariantBuilder b = new GenericVariantBuilder(false);
            b.appendDate((int) LocalDate.of(2024, 1, 15).toEpochDay());
            GenericVariant v = b.result();
            write.write(GenericRow.of(4, BinaryString.fromString("Dave"), v));

            b = new GenericVariantBuilder(false);
            b.appendTimestampNtz(
                    toEpochMicros(LocalDateTime.of(2024, 1, 15, 12, 30, 45, 123456000)));
            v = b.result();
            write.write(GenericRow.of(5, BinaryString.fromString("Eve"), v));

            b = new GenericVariantBuilder(false);
            b.appendTimestamp(toEpochMicros(Instant.parse("2024-01-15T12:30:45.123456Z")));
            v = b.result();
            write.write(GenericRow.of(6, BinaryString.fromString("Frank"), v));

            b = new GenericVariantBuilder(false);
            b.appendUuid(UUID.fromString("12345678-1234-5678-1234-567812345678"));
            v = b.result();
            write.write(GenericRow.of(7, BinaryString.fromString("Grace"), v));
            commit.commit(write.prepareCommit());
        }

        // Verify Java can read back what it wrote
        FileStoreTable readTable = (FileStoreTable) catalog.getTable(identifier);
        List<Split> splits = new ArrayList<>(readTable.newSnapshotReader().read().dataSplits());
        TableRead read = readTable.newRead();
        List<String> res =
                getResult(read, splits, row -> internalRowToString(row, readTable.rowType()));
        assertThat(res).hasSize(7);
        LOG.info("testJavaWriteVariantTable: wrote and read back {} VARIANT rows", res.size());

        // Also write a shredded VARIANT table for Python to read (variant_shredded_test).
        // The shredding schema shreds the 'age' (BIGINT) and 'city' (VARCHAR) sub-fields
        // of the 'payload' column so Python can exercise the shredded-read path.
        String shreddingJson =
                "{\"type\":\"ROW\",\"fields\":[{\"name\":\"payload\",\"type\":"
                        + "{\"type\":\"ROW\",\"fields\":["
                        + "{\"name\":\"age\",\"type\":\"BIGINT\"},"
                        + "{\"name\":\"city\",\"type\":\"VARCHAR\"}"
                        + "]}}]}";
        Identifier shreddedId = identifier("variant_shredded_test");
        catalog.dropTable(shreddedId, true);
        Schema shreddedSchema =
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("name", DataTypes.STRING())
                        .column("payload", DataTypes.VARIANT())
                        .option("bucket", "-1")
                        .option("parquet.variant.shreddingSchema", shreddingJson)
                        .build();
        catalog.createTable(shreddedId, shreddedSchema, false);

        FileStoreTable shreddedTable = (FileStoreTable) catalog.getTable(shreddedId);
        BatchWriteBuilder shreddedWriteBuilder = shreddedTable.newBatchWriteBuilder();
        try (BatchTableWrite shreddedWrite = shreddedWriteBuilder.newWrite();
                BatchTableCommit shreddedCommit = shreddedWriteBuilder.newCommit()) {
            shreddedWrite.write(
                    GenericRow.of(
                            1,
                            BinaryString.fromString("Alice"),
                            GenericVariant.fromJson("{\"age\":30,\"city\":\"Beijing\"}")));
            shreddedWrite.write(
                    GenericRow.of(
                            2,
                            BinaryString.fromString("Bob"),
                            GenericVariant.fromJson("{\"age\":25,\"city\":\"Shanghai\"}")));
            shreddedWrite.write(
                    GenericRow.of(
                            3,
                            BinaryString.fromString("Carol"),
                            GenericVariant.fromJson("[1,2,3]")));
            shreddedCommit.commit(shreddedWrite.prepareCommit());
        }

        FileStoreTable shreddedReadTable = (FileStoreTable) catalog.getTable(shreddedId);
        List<Split> shreddedSplits =
                new ArrayList<>(shreddedReadTable.newSnapshotReader().read().dataSplits());
        List<String> shreddedRes =
                getResult(
                        shreddedReadTable.newRead(),
                        shreddedSplits,
                        row -> internalRowToString(row, shreddedReadTable.rowType()));
        assertThat(shreddedRes).hasSize(3);
        LOG.info(
                "testJavaWriteVariantTable: wrote shredded VARIANT table '{}' with {} rows",
                shreddedId.getTableName(),
                shreddedRes.size());
    }

    /** Java reads a VARIANT-column table written by Python (Python→Java E2E). */
    @Test
    @EnabledIfSystemProperty(named = "run.e2e.tests", matches = "true")
    public void testJavaReadVariantTable() throws Exception {
        Identifier identifier = identifier("py_variant_test");
        FileStoreTable table = (FileStoreTable) catalog.getTable(identifier);
        List<Split> splits = new ArrayList<>(table.newSnapshotReader().read().dataSplits());
        TableRead read = table.newRead();
        List<String> res =
                getResult(read, splits, row -> internalRowToString(row, table.rowType()));
        assertThat(res).hasSize(7);

        // Verify the VARIANT column is present in the schema
        assertThat(table.rowType().getFieldNames()).contains("payload");
        assertThat(table.rowType().getTypeAt(table.rowType().getFieldIndex("payload")))
                .isEqualTo(DataTypes.VARIANT());

        // Verify each row's VARIANT payload can be decoded by Java
        List<Split> splits2 = new ArrayList<>(table.newSnapshotReader().read().dataSplits());
        try (org.apache.paimon.reader.RecordReader<InternalRow> reader =
                read.createReader(splits2)) {
            reader.forEachRemaining(
                    row -> {
                        int id = row.getInt(0);
                        if (id == 4) {
                            // null payload
                            assertThat(row.isNullAt(2)).isTrue();
                        } else {
                            assertThat(row.isNullAt(2)).isFalse();
                            GenericVariant v = (GenericVariant) row.getVariant(2);
                            assertThat(v).isNotNull();
                            if (id == 5) {
                                // DATE '2024-01-15'
                                assertThat(v.getType()).isEqualTo(Type.DATE);
                                assertThat(v.getLong())
                                        .isEqualTo(LocalDate.of(2024, 1, 15).toEpochDay());
                            } else if (id == 6) {
                                // TIMESTAMP_NTZ '2024-01-15 12:30:45.123456'
                                assertThat(v.getType()).isEqualTo(Type.TIMESTAMP_NTZ);
                                long expectedMicros =
                                        toEpochMicros(
                                                LocalDateTime.of(
                                                        2024, 1, 15, 12, 30, 45, 123456000));
                                assertThat(v.getLong()).isEqualTo(expectedMicros);
                            } else if (id == 7) {
                                // UUID '12345678-1234-5678-1234-567812345678'
                                assertThat(v.getType()).isEqualTo(Type.UUID);
                                assertThat(v.getUuid())
                                        .isEqualTo(
                                                UUID.fromString(
                                                        "12345678-1234-5678-1234-567812345678"));
                            }
                        }
                    });
        }
        LOG.info(
                "testJavaReadVariantTable: Java read {} VARIANT rows written by Python",
                res.size());

        // Also read the shredded VARIANT table written by Python (py_variant_shredded_test).
        // Python writes with variant.shreddingSchema to produce shredded Parquet; Java must
        // reassemble the shredded sub-columns back into VARIANT values.
        Identifier shreddedId = identifier("py_variant_shredded_test");
        FileStoreTable shreddedTable = (FileStoreTable) catalog.getTable(shreddedId);
        List<Split> shreddedSplits =
                new ArrayList<>(shreddedTable.newSnapshotReader().read().dataSplits());
        TableRead shreddedRead = shreddedTable.newRead();
        List<String> shreddedRes =
                getResult(
                        shreddedRead,
                        shreddedSplits,
                        row -> internalRowToString(row, shreddedTable.rowType()));
        assertThat(shreddedRes).hasSize(3);

        // Schema check: the logical type must still be VARIANT
        assertThat(shreddedTable.rowType().getFieldNames()).contains("payload");
        assertThat(
                        shreddedTable
                                .rowType()
                                .getTypeAt(shreddedTable.rowType().getFieldIndex("payload")))
                .isEqualTo(DataTypes.VARIANT());

        // Verify each row's VARIANT can be decoded
        List<Split> shreddedSplits2 =
                new ArrayList<>(shreddedTable.newSnapshotReader().read().dataSplits());
        try (org.apache.paimon.reader.RecordReader<InternalRow> reader =
                shreddedRead.createReader(shreddedSplits2)) {
            reader.forEachRemaining(
                    row -> {
                        assertThat(row.isNullAt(2)).isFalse();
                        org.apache.paimon.data.variant.Variant v = row.getVariant(2);
                        assertThat(v).isNotNull();
                    });
        }
        LOG.info(
                "testJavaReadVariantTable: Java read {} shredded VARIANT rows written by Python",
                shreddedRes.size());
    }

    private static long toEpochMicros(LocalDateTime dateTime) {
        return dateTime.toInstant(ZoneOffset.UTC).getEpochSecond() * 1_000_000L
                + dateTime.getNano() / 1000L;
    }

    private static long toEpochMicros(Instant instant) {
        return instant.getEpochSecond() * 1_000_000L + instant.getNano() / 1000L;
    }

    /** Step 1: Write 5 base files for compact conflict test. */
    @Test
    @EnabledIfSystemProperty(named = "run.e2e.tests", matches = "true")
    public void testCompactConflictWriteBase() throws Exception {
        Identifier id = identifier("compact_conflict_test");
        try {
            catalog.dropTable(id, true);
        } catch (Exception ignore) {
        }
        Schema schema =
                Schema.newBuilder()
                        .column("f0", DataTypes.INT())
                        .column("f1", DataTypes.STRING())
                        .column("f2", DataTypes.STRING())
                        .option(ROW_TRACKING_ENABLED.key(), "true")
                        .option(DATA_EVOLUTION_ENABLED.key(), "true")
                        .option(BUCKET.key(), "-1")
                        .build();
        catalog.createTable(id, schema, false);

        RowType fullType = schema.rowType().project(Arrays.asList("f0", "f1"));

        for (int fileIdx = 0; fileIdx < 5; fileIdx++) {
            int startId = fileIdx * 200;
            FileStoreTable t = (FileStoreTable) catalog.getTable(id);
            BatchWriteBuilder builder = t.newBatchWriteBuilder();
            try (BatchTableWrite w = builder.newWrite().withWriteType(fullType)) {
                for (int i = 0; i < 200; i++) {
                    w.write(
                            GenericRow.of(
                                    startId + i, BinaryString.fromString("n" + (startId + i))));
                }
                builder.newCommit().commit(w.prepareCommit());
            }
        }
        LOG.info("compact_conflict_test: 5 base files written (200 rows each, total 1000)");
    }

    /** Step 3: Run compact on compact_conflict_test table. */
    @Test
    @EnabledIfSystemProperty(named = "run.e2e.tests", matches = "true")
    public void testCompactConflictRunCompact() throws Exception {
        Identifier id = identifier("compact_conflict_test");
        doDataEvolutionCompact((FileStoreTable) catalog.getTable(id));
        LOG.info("compact_conflict_test: compact done, 5 files merged into 1 (1000 rows)");
    }

    /**
     * Step 1 for blob compact conflict test: write a blob table with 2 data files so compaction
     * will merge them. Each file has 100 rows of (id, name, blob_data).
     */
    @Test
    @EnabledIfSystemProperty(named = "run.e2e.tests", matches = "true")
    public void testBlobCompactConflictWriteBase() throws Exception {
        Identifier id = identifier("blob_compact_conflict_test");
        try {
            catalog.dropTable(id, true);
        } catch (Exception ignore) {
        }
        Schema schema =
                Schema.newBuilder()
                        .column("f0", DataTypes.INT())
                        .column("f1", DataTypes.STRING())
                        .column("f2", DataTypes.BLOB())
                        .option("target-file-size", "100 MB")
                        .option(ROW_TRACKING_ENABLED.key(), "true")
                        .option(DATA_EVOLUTION_ENABLED.key(), "true")
                        .option("compaction.min.file-num", "2")
                        .option(BUCKET.key(), "-1")
                        .build();
        catalog.createTable(id, schema, false);

        byte[] blobBytes = new byte[64];
        java.util.Random rng = new java.util.Random(42);

        FileStoreTable table = (FileStoreTable) catalog.getTable(id);
        BatchWriteBuilder builder = table.newBatchWriteBuilder();
        try (BatchTableWrite w = builder.newWrite()) {
            for (int i = 0; i < 100; i++) {
                rng.nextBytes(blobBytes);
                w.write(
                        GenericRow.of(
                                i,
                                BinaryString.fromString("name" + i),
                                new org.apache.paimon.data.BlobData(blobBytes.clone())));
            }
            builder.newCommit().commit(w.prepareCommit());
        }

        table = (FileStoreTable) catalog.getTable(id);
        builder = table.newBatchWriteBuilder();
        try (BatchTableWrite w = builder.newWrite()) {
            for (int i = 100; i < 200; i++) {
                rng.nextBytes(blobBytes);
                w.write(
                        GenericRow.of(
                                i,
                                BinaryString.fromString("name" + i),
                                new org.apache.paimon.data.BlobData(blobBytes.clone())));
            }
            builder.newCommit().commit(w.prepareCommit());
        }
        LOG.info("blob_compact_conflict_test: 2 base files written (100 rows each, total 200)");
    }

    /** Step 3 for blob compact conflict test: run compact. */
    @Test
    @EnabledIfSystemProperty(named = "run.e2e.tests", matches = "true")
    public void testBlobCompactConflictRunCompact() throws Exception {
        Identifier id = identifier("blob_compact_conflict_test");
        doDataEvolutionCompact((FileStoreTable) catalog.getTable(id), true);
        LOG.info("blob_compact_conflict_test: compact done (compactBlob=true)");
    }

    @Test
    @EnabledIfSystemProperty(named = "run.e2e.tests", matches = "true")
    public void testDataEvolutionWrite() throws Exception {
        for (String format : Arrays.asList("parquet", "orc", "avro")) {
            Identifier identifier = identifier("data_evolution_test_" + format);
            catalog.dropTable(identifier, true);
            Schema schema =
                    Schema.newBuilder()
                            .column("f0", DataTypes.INT())
                            .column("f1", DataTypes.STRING())
                            .column("f2", DataTypes.STRING())
                            .option(ROW_TRACKING_ENABLED.key(), "true")
                            .option(DATA_EVOLUTION_ENABLED.key(), "true")
                            .option(CoreOptions.FILE_FORMAT.key(), format)
                            .build();
            catalog.createTable(identifier, schema, false);

            RowType writeType0 = schema.rowType().project(Arrays.asList("f0", "f1"));
            RowType writeType1 = schema.rowType().project(Collections.singletonList("f2"));

            FileStoreTable table = (FileStoreTable) catalog.getTable(identifier);
            BatchWriteBuilder builder = table.newBatchWriteBuilder();

            // Write (f0, f1) columns
            try (BatchTableWrite write = builder.newWrite().withWriteType(writeType0)) {
                for (int i = 0; i < 5; i++) {
                    write.write(GenericRow.of(i, BinaryString.fromString("a" + i)));
                }
                builder.newCommit().commit(write.prepareCommit());
            }

            // Write (f2) column with setFirstRowId
            table = (FileStoreTable) catalog.getTable(identifier);
            long rowId = table.snapshotManager().latestSnapshot().nextRowId() - 5;
            builder = table.newBatchWriteBuilder();
            try (BatchTableWrite write = builder.newWrite().withWriteType(writeType1)) {
                for (int i = 0; i < 5; i++) {
                    write.write(GenericRow.of(BinaryString.fromString("b" + i)));
                }
                List<CommitMessage> messages = write.prepareCommit();
                setFirstRowId(messages, rowId);
                builder.newCommit().commit(messages);
            }

            LOG.info("data_evolution_test_{}: written 5 rows with partial columns", format);
        }
    }

    @Test
    @EnabledIfSystemProperty(named = "run.e2e.tests", matches = "true")
    public void testDataEvolutionDeletionVectorWrite() throws Exception {
        FileStoreTable table = writeDataEvolutionDvTable("data_evolution_dv_test", false);
        commitDeletionVectors(
                table,
                Arrays.asList(
                        new E2eDvSpec(new Range(0, 4), 1, 4),
                        new E2eDvSpec(new Range(5, 9), 5, 6, 7, 8, 9),
                        new E2eDvSpec(new Range(10, 14), 10, 12)));

        LOG.info("data_evolution_dv_test: written 15 rows with deletion vectors");
    }

    @Test
    @EnabledIfSystemProperty(named = "run.e2e.tests", matches = "true")
    public void testDataEvolutionBitmap64DeletionVectorWrite() throws Exception {
        FileStoreTable table = writeDataEvolutionDvTable("data_evolution_dv64_test", true);
        // Existing 32-bit deletion vectors are kept as they are, for example after
        // 'deletion-vectors.bitmap64' is enabled, so one index file can hold both formats.
        commitDeletionVectors(
                table,
                Collections.singletonList(new E2eDvSpec(new Range(0, 4), 1, 4)),
                BitmapDeletionVector::new);
        commitDeletionVectors(
                table,
                Arrays.asList(
                        new E2eDvSpec(new Range(5, 9), 5, 6, 7, 8, 9),
                        new E2eDvSpec(new Range(10, 14), 10, 12)),
                Bitmap64DeletionVector::new);

        IndexFileHandler indexFileHandler = table.store().newIndexFileHandler();
        Map<String, DeletionVector> deletionVectors =
                indexFileHandler.readAllDeletionVectors(
                        BinaryRow.EMPTY_ROW,
                        UNAWARE_BUCKET,
                        indexFileHandler.scan(
                                table.latestSnapshot().get(),
                                DELETION_VECTORS_INDEX,
                                BinaryRow.EMPTY_ROW,
                                UNAWARE_BUCKET));
        assertThat(deletionVectors.values())
                .extracting(dv -> dv.getClass().getSimpleName())
                .containsExactlyInAnyOrder(
                        "BitmapDeletionVector", "Bitmap64DeletionVector", "Bitmap64DeletionVector");
        LOG.info(
                "data_evolution_dv64_test: written 15 rows with 32-bit and 64-bit deletion vectors");
    }

    private FileStoreTable writeDataEvolutionDvTable(String name, boolean bitmap64)
            throws Exception {
        Identifier identifier = identifier(name);
        catalog.dropTable(identifier, true);
        Schema schema =
                Schema.newBuilder()
                        .column("f0", DataTypes.INT())
                        .column("f1", DataTypes.STRING())
                        .column("f2", DataTypes.STRING())
                        .column("f3", DataTypes.BLOB())
                        .option(CoreOptions.FILE_FORMAT.key(), "parquet")
                        .option(TARGET_FILE_SIZE.key(), "128 MB")
                        .option(CoreOptions.BLOB_TARGET_FILE_SIZE.key(), "1 b")
                        .option(ROW_TRACKING_ENABLED.key(), "true")
                        .option(DATA_EVOLUTION_ENABLED.key(), "true")
                        .option(DELETION_VECTORS_ENABLED.key(), "true")
                        .option(DELETION_VECTOR_BITMAP64.key(), String.valueOf(bitmap64))
                        .build();
        catalog.createTable(identifier, schema, false);

        FileStoreTable table = (FileStoreTable) catalog.getTable(identifier);
        for (int batch = 0; batch < 3; batch++) {
            BatchWriteBuilder builder = table.newBatchWriteBuilder();
            try (BatchTableWrite write = builder.newWrite();
                    BatchTableCommit commit = builder.newCommit()) {
                for (int rowId = batch * 5; rowId < batch * 5 + 5; rowId++) {
                    write.write(
                            GenericRow.of(
                                    rowId,
                                    BinaryString.fromString("name-" + rowId),
                                    BinaryString.fromString("base-" + rowId),
                                    new BlobData(new byte[] {(byte) rowId})));
                }
                commit.commit(write.prepareCommit());
            }
        }
        return table;
    }

    /** Read data evolution tables written by Python. */
    @Test
    @EnabledIfSystemProperty(named = "run.e2e.tests", matches = "true")
    public void testReadDataEvolutionTable() throws Exception {
        for (String format : Arrays.asList("parquet", "orc", "avro")) {
            Identifier identifier = identifier("data_evolution_test_py_" + format);
            FileStoreTable table = (FileStoreTable) catalog.getTable(identifier);
            ReadBuilder readBuilder = table.newReadBuilder();
            List<Split> splits = new ArrayList<>(readBuilder.newScan().plan().splits());
            TableRead read = readBuilder.newRead();
            List<String> res =
                    getResult(
                            read,
                            splits,
                            row -> DataFormatTestUtil.toStringNoRowKind(row, table.rowType()));
            assertThat(res).hasSize(5);
            LOG.info("data_evolution_test_py_{}: read {} rows", format, res.size());
        }
    }

    private void commitDeletionVectors(FileStoreTable table, List<E2eDvSpec> deletionVectorSpecs)
            throws Exception {
        commitDeletionVectors(table, deletionVectorSpecs, BitmapDeletionVector::new);
    }

    private void commitDeletionVectors(
            FileStoreTable table,
            List<E2eDvSpec> deletionVectorSpecs,
            Supplier<DeletionVector> newDeletionVector)
            throws Exception {
        BaseAppendDeleteFileMaintainer maintainer =
                BaseAppendDeleteFileMaintainer.forUnawareAppend(
                        table.store().newIndexFileHandler(),
                        table.latestSnapshot().get(),
                        BinaryRow.EMPTY_ROW);
        Map<Range, String> anchorFiles = anchorFilesByRange(table);

        for (E2eDvSpec spec : deletionVectorSpecs) {
            DeletionVector deletionVector = newDeletionVector.get();
            for (long rowId : spec.deletedRowIds) {
                deletionVector.delete(rowId - spec.range.from);
            }
            maintainer.notifyNewDeletionVector(anchorFiles.get(spec.range), deletionVector);
        }

        List<IndexFileMeta> newIndexFiles = new ArrayList<>();
        List<IndexFileMeta> deletedIndexFiles = new ArrayList<>();
        for (IndexManifestEntry entry : maintainer.persist()) {
            if (entry.kind() == FileKind.ADD) {
                newIndexFiles.add(entry.indexFile());
            } else if (entry.kind() == FileKind.DELETE) {
                deletedIndexFiles.add(entry.indexFile());
            }
        }

        table.newBatchWriteBuilder()
                .newCommit()
                .commit(
                        Collections.singletonList(
                                new CommitMessageImpl(
                                        BinaryRow.EMPTY_ROW,
                                        UNAWARE_BUCKET,
                                        null,
                                        new DataIncrement(
                                                Collections.emptyList(),
                                                Collections.emptyList(),
                                                Collections.emptyList(),
                                                newIndexFiles,
                                                deletedIndexFiles),
                                        CompactIncrement.emptyIncrement())));
    }

    private Map<Range, String> anchorFilesByRange(FileStoreTable table) {
        List<DataFileMeta> dataFiles =
                table.store().newScan().plan().files().stream()
                        .map(ManifestEntry::file)
                        .collect(Collectors.toList());
        RangeHelper<DataFileMeta> rangeHelper = new RangeHelper<>(DataFileMeta::nonNullRowIdRange);
        Map<Range, String> result = new HashMap<>();
        for (List<DataFileMeta> group : rangeHelper.mergeOverlappingRanges(dataFiles)) {
            DataFileMeta anchor = retrieveAnchorFile(group, file -> file);
            result.put(anchor.nonNullRowIdRange(), anchor.fileName());
        }
        return result;
    }

    private List<CommitMessage> buildSortedIndex(
            FileStoreTable table, String indexType, String indexFieldName) throws Exception {
        SortedGlobalIndexScanner scanner =
                new SortedGlobalIndexScanner(table, indexType)
                        .withIndexFields(Collections.singletonList(indexFieldName));
        ScanResult<DataSplit> scanResult =
                scanner.scan()
                        .orElseThrow(
                                () ->
                                        new IllegalStateException(
                                                "Expected scan result when building index."));
        List<CommitMessage> commitMessages = new ArrayList<>();
        for (DataSplit dataSplit : scanResult.entries()) {
            commitMessages.addAll(
                    SortedGlobalIndexTestUtils.buildIndex(
                            table,
                            indexType,
                            indexFieldName,
                            dataSplit,
                            scanResult.scanSnapshotId()));
        }
        return commitMessages;
    }

    private static class E2eDvSpec {

        private final Range range;
        private final long[] deletedRowIds;

        private E2eDvSpec(Range range, long... deletedRowIds) {
            this.range = range;
            this.deletedRowIds = deletedRowIds;
        }
    }

    private void setFirstRowId(List<CommitMessage> messages, long firstRowId) {
        messages.forEach(
                c -> {
                    CommitMessageImpl impl = (CommitMessageImpl) c;
                    List<DataFileMeta> newFiles =
                            new ArrayList<>(impl.newFilesIncrement().newFiles());
                    impl.newFilesIncrement().newFiles().clear();
                    impl.newFilesIncrement()
                            .newFiles()
                            .addAll(
                                    newFiles.stream()
                                            .map(f -> f.assignFirstRowId(firstRowId))
                                            .collect(Collectors.toList()));
                });
    }

    private void doDataEvolutionCompact(FileStoreTable table) throws Exception {
        doDataEvolutionCompact(table, false);
    }

    private void doDataEvolutionCompact(FileStoreTable table, boolean compactBlob)
            throws Exception {
        DataEvolutionCompactCoordinator coordinator =
                new DataEvolutionCompactCoordinator(
                        table, compactBlob, false, table.latestSnapshot().get());
        List<CommitMessage> messages = new ArrayList<>();
        try {
            List<DataEvolutionCompactTask> tasks;
            while (!(tasks = coordinator.plan()).isEmpty()) {
                for (DataEvolutionCompactTask task : tasks) {
                    messages.add(task.doCompact(table, "test-compact"));
                }
            }
        } catch (EndOfScanException ignore) {
        }
        if (!messages.isEmpty()) {
            table.newBatchWriteBuilder().newCommit().commit(messages);
        }
    }

    private static String rowToStringWithStruct(InternalRow row, RowType type) {
        StringBuilder build = new StringBuilder();
        build.append(row.getRowKind().shortString()).append("[");
        for (int i = 0; i < type.getFieldCount(); i++) {
            if (i != 0) {
                build.append(", ");
            }
            if (row.isNullAt(i)) {
                build.append("NULL");
            } else {
                InternalRow.FieldGetter fieldGetter =
                        InternalRow.createFieldGetter(type.getTypeAt(i), i);
                Object field = fieldGetter.getFieldOrNull(row);
                build.append(DataFormatTestUtil.getDataFieldString(field, type.getTypeAt(i)));
            }
        }
        build.append("]");
        return build.toString();
    }
}
